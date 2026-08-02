import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture
def client():
    app = create_app(db_path=":memory:", start_worker=False)
    with TestClient(app) as c:
        yield c
    app.state.worker_manager.stop()


def _wait_for_status(client, job_id, statuses, timeout=3.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = client.get(f"/jobs/{job_id}")
        assert r.status_code == 200
        data = r.json()
        if data["status"] in statuses:
            return data
        time.sleep(0.05)
    raise AssertionError(f"job did not reach {statuses}, last={data['status']}")


def test_submit_and_get_job(client):
    r = client.post("/jobs", json={"documentId": "DOC-11"})
    assert r.status_code == 201
    job = r.json()
    assert job["documentId"] == "DOC-11"
    assert job["status"] == "QUEUED"
    assert job["redactionVersion"] == "R2"

    r2 = client.get(f"/jobs/{job['jobId']}")
    assert r2.status_code == 200
    detail = r2.json()
    assert len(detail["pages"]) == 3
    assert [p["pageId"] for p in detail["pages"]] == ["P-11-1", "P-11-2", "P-11-3"]


def test_submit_unknown_document_returns_404(client):
    r = client.post("/jobs", json={"documentId": "NOPE"})
    assert r.status_code == 404


def test_get_nonexistent_job_returns_404(client):
    r = client.get("/jobs/does-not-exist")
    assert r.status_code == 404


def test_worker_processes_job_to_completion(client):
    r = client.post("/jobs", json={"documentId": "DOC-11"})
    job_id = r.json()["jobId"]

    app = client.app
    worker = app.state.container.build_worker()
    worker.run_job(job_id)

    detail = _wait_for_status(client, job_id, ["COMPLETED"])
    assert detail["manifest"] is not None
    assert detail["manifest"]["redaction_version"] == "R2"


def test_cancel_queued_job(client):
    r = client.post("/jobs", json={"documentId": "DOC-12"})
    job_id = r.json()["jobId"]
    r2 = client.post(f"/jobs/{job_id}/cancel")
    assert r2.status_code == 200
    assert r2.json()["status"] == "CANCELLED"

    detail = client.get(f"/jobs/{job_id}").json()
    assert detail["manifest"] is None


def test_retry_failed_job(client, container=None):
    app = client.app
    c = app.state.container
    c.ocr._outcomes["P-12-1"] = {"attempt1": "TIMEOUT", "attempt2": "TIMEOUT", "attempt3": "TIMEOUT"}

    r = client.post("/jobs", json={"documentId": "DOC-12"})
    job_id = r.json()["jobId"]
    worker = c.build_worker()
    worker.run_job(job_id)

    detail = client.get(f"/jobs/{job_id}").json()
    assert detail["status"] == "FAILED"

    c.ocr._outcomes["P-12-1"] = {"attempt1": "HEADING: 法律援助决定书"}
    r2 = client.post(f"/jobs/{job_id}/retry")
    assert r2.status_code == 200
    assert r2.json()["status"] in ("QUEUED", "PROCESSING")

    worker2 = c.build_worker()
    worker2.run_job(job_id)
    detail = client.get(f"/jobs/{job_id}").json()
    assert detail["status"] == "COMPLETED"
    assert detail["manifest"] is not None


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}
