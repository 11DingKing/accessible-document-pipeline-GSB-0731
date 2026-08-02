"""End-to-end API flow: setup, submit, query, cancel, retry, manifest."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import AppContainer, create_app


@pytest.fixture()
def client(env):
    container = AppContainer(
        storage=env.storage,
        documents=env.documents,
        jobs=env.jobs,
        worker=env.worker("api-worker"),
    )
    with TestClient(create_app(container, start_worker=False)) as test_client:
        yield test_client


def test_full_conversion_flow(client):
    submit = client.post("/jobs", json={"documentId": "DOC-12"})
    assert submit.status_code == 202
    job_id = submit.json()["jobId"]
    assert submit.json()["status"] == "QUEUED"
    assert submit.json()["redactionVersion"] == "R2"  # R2 succeeds R1

    # worker is driven manually in tests (no background loop)
    container = client.app.state.container
    assert container.worker.run_until_idle() == 1

    view = client.get(f"/jobs/{job_id}").json()
    assert view["status"] == "SUCCEEDED"
    assert view["attempts"] == 1
    assert view["pagesTotal"] == 1
    assert view["pagesCompleted"] == 1
    assert view["pendingAltText"] == ["P-12-1"]

    manifest = client.get("/documents/DOC-12/manifest")
    assert manifest.status_code == 200
    body = manifest.json()
    assert body["manifestVersion"] == "artifact.v2"  # R2 -> artifact.v2
    assert body["redactionVersion"] == "R2"
    assert body["manifestHash"] == view["manifestHash"]
    assert [p["pageId"] for p in body["pages"]] == ["P-12-1"]
    # heading extracted into the outline for screen readers
    assert body["outline"] == [
        {"blockId": "P-12-1#b0", "pageId": "P-12-1", "text": "法律援助决定书", "level": 1}
    ]
    assert body["readingOrder"] == ["P-12-1#b0"]
    assert body["pendingAltText"] == ["P-12-1"]


def test_register_document_then_process(client):
    created = client.post(
        "/documents",
        json={"documentId": "DOC-99", "pages": [{"pageId": "P-99-1", "kind": "TEXT"}]},
    )
    assert created.status_code == 201
    assert created.json()["pages"] == [{"pageId": "P-99-1", "pageIndex": 0, "kind": "TEXT"}]

    assert client.get("/documents/DOC-99").status_code == 200
    job = client.post("/jobs", json={"documentId": "DOC-99"}).json()
    client.app.state.container.worker.run_until_idle()
    assert client.get(f"/jobs/{job['jobId']}").json()["status"] == "SUCCEEDED"


def test_unknown_document_returns_404(client):
    assert client.post("/jobs", json={"documentId": "NOPE"}).status_code == 404
    assert client.get("/documents/NOPE").status_code == 404
    assert client.get("/jobs/job-nope").status_code == 404
    assert client.get("/documents/NOPE/manifest").status_code == 404


def test_unknown_redaction_version_returns_422(client):
    response = client.post("/jobs", json={"documentId": "DOC-11", "redactionVersion": "R9"})
    assert response.status_code == 422


def test_cancel_via_api(client):
    job = client.post("/jobs", json={"documentId": "DOC-11"}).json()
    cancelled = client.post(f"/jobs/{job['jobId']}/cancel")
    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "CANCELLED"
    # cancelling again is a conflict: the job is already terminal
    assert client.post(f"/jobs/{job['jobId']}/cancel").status_code == 409
    # a cancelled job is never picked up, so it can never publish
    assert client.app.state.container.worker.run_until_idle() == 0
    assert client.get("/documents/DOC-11/manifest").status_code == 404


def test_retry_only_allowed_from_failed(client):
    job = client.post("/jobs", json={"documentId": "DOC-11"}).json()
    # QUEUED -> retry is not meaningful
    assert client.post(f"/jobs/{job['jobId']}/retry").status_code == 409

    container = client.app.state.container
    container.worker.run_until_idle()  # OCR attempt1 times out -> FAILED
    failed = client.get(f"/jobs/{job['jobId']}").json()
    assert failed["status"] == "FAILED"
    assert "P-11-2" in failed["error"]

    retried = client.post(f"/jobs/{job['jobId']}/retry")
    assert retried.status_code == 200
    assert retried.json()["status"] == "QUEUED"

    container.worker.run_until_idle()  # attempt2 succeeds
    final = client.get(f"/jobs/{job['jobId']}").json()
    assert final["status"] == "SUCCEEDED"
    assert final["attempts"] == 2
    assert client.post(f"/jobs/{job['jobId']}/retry").status_code == 409


def test_attempts_endpoint_exposes_ledger(client):
    assert client.get("/jobs/job-nope/attempts").status_code == 404

    job = client.post("/jobs", json={"documentId": "DOC-11"}).json()
    container = client.app.state.container
    container.worker.run_until_idle()  # P-11-2 OCR timeout -> FAILED
    client.post(f"/jobs/{job['jobId']}/retry")
    container.worker.run_until_idle()  # succeeds

    attempts = client.get(f"/jobs/{job['jobId']}/attempts")
    assert attempts.status_code == 200
    p112 = [a for a in attempts.json() if a["pageId"] == "P-11-2"]
    assert [(a["ordinal"], a["status"], a["jobRunEpoch"]) for a in p112] == [
        (1, "FAILED", 1),
        (2, "SUCCEEDED", 2),
    ]
    for a in p112:
        assert a["attemptId"].startswith("att-")
        assert a["workerId"] == "api-worker"
        assert len(a["inputHash"]) == 64
    assert "OCR timed out" in p112[0]["error"]
    assert p112[0]["inputHash"] != p112[1]["inputHash"]


def test_rerun_plan_and_versioned_manifests_via_api(client):
    container = client.app.state.container

    # R1 baseline on the DOC-R3 fixture (both-hit page, phone-only page, clean page)
    job1 = client.post("/jobs", json={"documentId": "DOC-R3", "redactionVersion": "R1"}).json()
    container.worker.run_until_idle()
    v1 = client.get("/documents/DOC-R3/manifest", params={"version": "artifact.v1"})
    assert v1.status_code == 200
    assert v1.json()["redactionVersion"] == "R1"

    # precise rerun set for the R2 upgrade
    plan = client.get("/documents/DOC-R3/rerun-plan", params={"redactionVersion": "R2"})
    assert plan.status_code == 200
    assert plan.json()["manifestVersion"] == "artifact.v2"
    assert {p["pageId"]: p["action"] for p in plan.json()["pages"]} == {
        "P-R3-1": "RERUN",
        "P-R3-2": "RERUN",
        "P-R3-3": "REUSE",
    }
    assert client.get("/documents/NOPE/rerun-plan").status_code == 404

    # run the upgrade
    job2 = client.post("/jobs", json={"documentId": "DOC-R3", "redactionVersion": "R2"}).json()
    container.worker.run_until_idle()
    assert client.get(f"/jobs/{job2['jobId']}").json()["status"] == "SUCCEEDED"

    # only the affected pages got attempts
    attempts = client.get(f"/jobs/{job2['jobId']}/attempts").json()
    assert [a["pageId"] for a in attempts] == ["P-R3-1", "P-R3-2"]

    # latest manifest is now the complete v2; v1 is still there, unchanged
    latest = client.get("/documents/DOC-R3/manifest").json()
    assert latest["manifestVersion"] == "artifact.v2"
    assert latest["redactionVersion"] == "R2"
    v1_after = client.get("/documents/DOC-R3/manifest", params={"version": "artifact.v1"}).json()
    assert v1_after["manifestHash"] == v1.json()["manifestHash"]
    assert latest["readingOrder"] == v1_after["readingOrder"]
