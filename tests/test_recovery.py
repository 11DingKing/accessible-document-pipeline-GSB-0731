import threading
import time

import pytest

from app.application.worker import LeaseConfig, Worker
from app.domain.services import ProcessingContext
from tests.conftest import (
    LONG_LEASE,
    artifact_hashes,
    build_fresh,
    comparable_manifest,
    run_to_completion,
)


def test_ocr_timeout_retried_and_matches_baseline(container):
    baseline = comparable_manifest(run_to_completion(build_fresh(), "DOC-11"))

    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]
    worker = container.build_worker("w-timeout")
    result = worker.run_job(job_id)
    assert result == "COMPLETED"

    detail = container.jobs.get_job_detail(job_id)
    assert container.ocr.attempts_for("P-11-2") == 2
    assert comparable_manifest(detail) == baseline


def test_crash_before_manifest_publish_then_recovery(container):
    baseline = comparable_manifest(run_to_completion(build_fresh(), "DOC-11"))

    container.fault_storage.fail_manifest_publishes_remaining = 1
    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]
    worker = container.build_worker("w-crash")

    with pytest.raises(RuntimeError, match="injected manifest storage crash"):
        worker.run_job(job_id)

    assert container.repo.get_manifest(job_id) is None
    pages = container.repo.list_pages(job_id)
    assert all(p["status"] == "COMPLETED" for p in pages)

    worker2 = container.build_worker("w-recovery")
    result = worker2.run_job(job_id)
    assert result == "COMPLETED"

    detail = container.jobs.get_job_detail(job_id)
    assert detail["manifest"] is not None
    assert comparable_manifest(detail) == baseline
    assert container.fault_storage.manifest_publish_attempts == 2


def test_manifest_not_published_when_storage_always_crashes(container):
    container.fault_storage.fail_manifest_publishes_remaining = 5
    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]
    worker = container.build_worker("w-crash")
    with pytest.raises(RuntimeError):
        worker.run_job(job_id)
    assert container.repo.get_manifest(job_id) is None


def test_partial_page_progress_is_persisted(container):
    def fail_on_p11_2(key: str) -> None:
        if "P-11-2" in key:
            raise RuntimeError("injected crash after first page")

    container.fault_storage.before_artifact_store = fail_on_p11_2
    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]
    worker = container.build_worker("w-partial")

    with pytest.raises(RuntimeError):
        worker.run_job(job_id)

    pages = container.repo.list_pages(job_id)
    by_id = {p["page_id"]: p for p in pages}
    assert by_id["P-11-1"]["status"] == "COMPLETED"
    assert by_id["P-11-2"]["status"] == "PENDING"
    assert container.repo.get_artifact("P-11-1", "R2") is not None
    assert container.repo.get_artifact("P-11-2", "R2") is None

    container.fault_storage.before_artifact_store = None
    worker2 = container.build_worker("w-resume")
    result = worker2.run_job(job_id)
    assert result == "COMPLETED"
    detail = container.jobs.get_job_detail(job_id)
    baseline = comparable_manifest(run_to_completion(build_fresh(), "DOC-11"))
    assert comparable_manifest(detail) == baseline

    converter_calls = container.converter.calls
    p11_1_calls = [c for c in converter_calls if c[1] == "P-11-1"]
    assert len(p11_1_calls) == 1


def test_two_workers_same_document_no_duplicate_manifest(container):
    baseline = comparable_manifest(run_to_completion(build_fresh(), "DOC-11"))

    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    results = {}
    terminal = {"COMPLETED", "FAILED", "CANCELLED"}
    start_barrier = threading.Barrier(2)

    def run(wid):
        w = container.build_worker(wid)
        start_barrier.wait()
        for _ in range(500):
            try:
                out = w.run_job(job_id)
            except Exception:
                time.sleep(0.005)
                continue
            if out in terminal:
                results[wid] = out
                return
            time.sleep(0.005)
        job = container.repo.get_job(job_id)
        results[wid] = job["status"] if job else "NOT_FOUND"

    t1 = threading.Thread(target=run, args=("wA",))
    t2 = threading.Thread(target=run, args=("wB",))
    t1.start()
    t2.start()
    t1.join(timeout=20)
    t2.join(timeout=20)

    assert results.get("wA") == "COMPLETED", f"wA={results.get('wA')}"
    assert results.get("wB") == "COMPLETED", f"wB={results.get('wB')}"

    detail = container.jobs.get_job_detail(job_id)
    assert detail["job"]["status"] == "COMPLETED"
    assert detail["manifest"] is not None
    artifacts = container.repo.list_artifacts(job_id)
    assert len(artifacts) == 3
    page_ids = [a["page_id"] for a in artifacts]
    assert len(page_ids) == len(set(page_ids))
    assert comparable_manifest(detail) == baseline


def test_lease_expiry_takeover(container):
    baseline = comparable_manifest(run_to_completion(build_fresh(), "DOC-12"))

    container.jobs.submit_job("DOC-12")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]
    job = container.repo.get_job(job_id)

    in_ocr = threading.Event()
    release_ocr = threading.Event()

    def before_call(ref, attempt):
        in_ocr.set()

    container.ocr.before_call = before_call
    container.ocr.blockers["P-12-1"] = release_ocr

    worker_a = Worker(
        container.repo,
        container.processor,
        container.publisher,
        container.clock,
        worker_id="worker-A",
        lease_config=LONG_LEASE,
    )

    a_result = {}

    def a_run():
        a_result["out"] = worker_a.run_job(job_id)

    t = threading.Thread(target=a_run)
    t.start()

    assert in_ocr.wait(timeout=2.0)
    page = container.repo.get_page(job_id, "P-12-1")
    assert page["lease_owner"] == "worker-A"

    container.repo.update_page(
        job_id, "P-12-1", {"lease_expires_at": "2000-01-01T00:00:00+00:00"}
    )

    worker_b = Worker(
        container.repo,
        container.processor,
        container.publisher,
        container.clock,
        worker_id="worker-B",
        lease_config=LONG_LEASE,
    )
    claimed = container.repo.claim_next_page(
        job_id, "worker-B", container.clock.now_iso(), "2999-01-01T00:00:00+00:00"
    )
    assert claimed is not None
    assert claimed["page_id"] == "P-12-1"
    assert claimed["lease_owner"] == "worker-B"

    release_ocr.set()
    t.join(timeout=5)
    assert a_result["out"] in ("CANCELLED", "IDLE", "COMPLETED")

    b_ctx = ProcessingContext(
        job_id=job_id,
        document_id=job["document_id"],
        redaction_version=job["redaction_version"],
        worker_id="worker-B",
    )
    page_b = container.repo.get_page(job_id, "P-12-1")
    artifact = container.processor.process_page(b_ctx, page_b)
    assert artifact is not None
    assert artifact.page_id == "P-12-1"
    published = container.publisher.try_publish(b_ctx)
    assert published is True

    detail = container.jobs.get_job_detail(job_id)
    assert detail["job"]["status"] == "COMPLETED"
    artifacts = container.repo.list_artifacts(job_id)
    assert len(artifacts) == 1
    assert artifacts[0]["page_id"] == "P-12-1"
    assert comparable_manifest(detail) == baseline


def test_cancelled_job_never_publishes_manifest(container):
    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    in_ocr = threading.Event()
    release_ocr = threading.Event()

    def before_call(ref, attempt):
        in_ocr.set()

    container.ocr.before_call = before_call
    container.ocr.blockers["P-11-2"] = release_ocr

    worker = container.build_worker("w-cancel")
    done = threading.Event()
    outcome = {}

    def run():
        outcome["result"] = worker.run_job(job_id)
        done.set()

    t = threading.Thread(target=run)
    t.start()

    assert in_ocr.wait(timeout=2.0)
    cancel_result = container.jobs.cancel_job(job_id)
    assert cancel_result["cancel_requested"] is True

    release_ocr.set()
    assert done.wait(timeout=5.0)
    assert outcome["result"] == "CANCELLED"

    detail = container.jobs.get_job_detail(job_id)
    assert detail["job"]["status"] == "CANCELLED"
    assert detail["manifest"] is None


def test_cancel_race_completing_page_does_not_publish(container):
    container.jobs.submit_job("DOC-12")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    in_ocr = threading.Event()
    release_ocr = threading.Event()

    def before_call(ref, attempt):
        in_ocr.set()

    container.ocr.before_call = before_call
    container.ocr.blockers["P-12-1"] = release_ocr

    worker = container.build_worker("w-race")
    outcome = {}
    done = threading.Event()

    def run():
        outcome["result"] = worker.run_job(job_id)
        done.set()

    t = threading.Thread(target=run)
    t.start()

    assert in_ocr.wait(timeout=2.0)
    container.jobs.cancel_job(job_id)
    release_ocr.set()

    assert done.wait(timeout=5.0)
    assert outcome["result"] == "CANCELLED"
    detail = container.jobs.get_job_detail(job_id)
    assert detail["manifest"] is None
    assert detail["job"]["status"] == "CANCELLED"
