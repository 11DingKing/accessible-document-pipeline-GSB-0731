"""End-to-end HTTP flow through the FastAPI app."""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import AppContainer, build_container, create_app


@pytest.fixture
def client():
    container = build_container(":memory:")
    app = create_app(container)
    # Deliberately do NOT enter the TestClient context manager: that would start
    # the background worker loop, which would race the manual drain below. Tests
    # drive the worker by hand for determinism.
    test_client = TestClient(app)
    yield test_client, container


def _drain(container):
    container.worker.run_until_idle()


def test_full_conversion_flow(client):
    test_client, container = client
    resp = test_client.post("/jobs", json={"documentId": "DOC-12", "redactionVersion": "R2"})
    assert resp.status_code == 202
    job_id = resp.json()["jobId"]
    _drain(container)
    view = test_client.get(f"/jobs/{job_id}").json()
    assert view["status"] == "SUCCEEDED"
    assert view["pagesCompleted"] == 1
    manifest = test_client.get(
        "/documents/DOC-12/manifest", params={"manifestVersion": "artifact.v2"}
    )
    assert manifest.status_code == 200
    assert manifest.json()["readingOrder"] == ["P-12-1#b0"]


def test_register_document_then_process(client):
    test_client, container = client
    resp = test_client.post(
        "/documents",
        json={"documentId": "DOC-A", "pages": [{"pageId": "PA-1", "kind": "TEXT"}]},
    )
    assert resp.status_code == 201
    job = test_client.post("/jobs", json={"documentId": "DOC-A"}).json()
    _drain(container)
    view = test_client.get(f"/jobs/{job['jobId']}").json()
    assert view["status"] == "SUCCEEDED"


def test_unknown_document_returns_404(client):
    test_client, _ = client
    resp = test_client.post("/jobs", json={"documentId": "NOPE", "redactionVersion": "R2"})
    assert resp.status_code == 404
    assert test_client.get("/documents/NOPE").status_code == 404


def test_unknown_redaction_version_returns_422(client):
    test_client, _ = client
    resp = test_client.post("/jobs", json={"documentId": "DOC-12", "redactionVersion": "R9"})
    assert resp.status_code == 422


def test_cancel_via_api(client):
    test_client, container = client
    job = test_client.post("/jobs", json={"documentId": "DOC-12", "redactionVersion": "R2"}).json()
    resp = test_client.post(f"/jobs/{job['jobId']}/cancel")
    assert resp.status_code == 200
    assert resp.json()["status"] == "CANCELLED"
    _drain(container)
    assert test_client.get(f"/jobs/{job['jobId']}").json()["status"] == "CANCELLED"


def test_retry_only_allowed_from_failed(client):
    test_client, container = client
    job = test_client.post("/jobs", json={"documentId": "DOC-11", "redactionVersion": "R2"}).json()
    _drain(container)
    assert test_client.get(f"/jobs/{job['jobId']}").json()["status"] == "FAILED"
    assert test_client.post(f"/jobs/{job['jobId']}/retry").status_code == 200
    _drain(container)
    assert test_client.get(f"/jobs/{job['jobId']}").json()["status"] == "SUCCEEDED"
    # Retrying a succeeded job is a conflict.
    assert test_client.post(f"/jobs/{job['jobId']}/retry").status_code == 409


def test_attempts_endpoint_exposes_ledger(client):
    test_client, container = client
    job = test_client.post("/jobs", json={"documentId": "DOC-11", "redactionVersion": "R2"}).json()
    _drain(container)
    attempts = test_client.get(f"/jobs/{job['jobId']}/attempts")
    assert attempts.status_code == 200
    rows = attempts.json()
    assert len(rows) >= 1
    assert all(r["attemptId"].startswith("att-") for r in rows)


def test_rerun_plan_and_versioned_manifests_via_api(client):
    test_client, container = client
    job = test_client.post("/jobs", json={"documentId": "DOC-11", "redactionVersion": "R1"}).json()
    _drain(container)
    # DOC-11's P-11-2 times out on its first OCR attempt (per materials), so the
    # first run fails; a retry recovers it.
    if test_client.get(f"/jobs/{job['jobId']}").json()["status"] == "FAILED":
        test_client.post(f"/jobs/{job['jobId']}/retry")
        _drain(container)
    assert test_client.get(f"/jobs/{job['jobId']}").json()["status"] == "SUCCEEDED"
    plan = test_client.get("/documents/DOC-11/rerun-plan", params={"redactionVersion": "R2"}).json()
    actions = {p["pageId"]: p["action"] for p in plan["pages"]}
    assert actions["P-11-3"] == "RERUN"
    assert actions["P-11-2"] == "REUSE"
