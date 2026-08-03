from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import pytest

from app.domain.services import ProcessingContext
from tests.conftest import build_fresh, comparable_manifest, run_to_completion


def _run_until_done(container, job_id, worker_id, iterations=1000):
    w = container.build_worker(worker_id)
    for _ in range(iterations):
        try:
            out = w.run_job(job_id)
        except Exception:
            time.sleep(0.002)
            continue
        if out in ("COMPLETED", "FAILED", "CANCELLED", "NOT_FOUND"):
            return out
        time.sleep(0.002)
    job = container.repo.get_job(job_id)
    return job["status"] if job else "NOT_FOUND"


def test_eight_concurrent_workers_single_manifest_and_artifacts():
    container = build_fresh()
    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    worker_ids = [f"stress-w{i}" for i in range(8)]
    results = {}
    barrier = threading.Barrier(len(worker_ids))

    def run(wid):
        barrier.wait()
        results[wid] = _run_until_done(container, job_id, wid)

    with ThreadPoolExecutor(max_workers=len(worker_ids)) as pool:
        futures = [pool.submit(run, wid) for wid in worker_ids]
        for f in as_completed(futures):
            f.result(timeout=30)

    assert all(v == "COMPLETED" for v in results.values()), results

    detail = container.jobs.get_job_detail(job_id)
    assert detail["job"]["status"] == "COMPLETED"
    manifests = container.repo.list_manifests(job_id)
    assert len(manifests) == 1, f"expected 1 manifest, got {len(manifests)}"
    assert manifests[0]["redaction_version"] == "R2"

    artifacts = container.repo.list_artifacts(job_id, "R2")
    assert len(artifacts) == 3
    page_ids = [a["page_id"] for a in artifacts]
    assert len(page_ids) == len(set(page_ids))
    assert set(page_ids) == {"P-11-1", "P-11-2", "P-11-3"}

    for pid in page_ids:
        attempts = container.repo.list_attempts(job_id, pid)
        completed = [a for a in attempts if a["status"] == "COMPLETED"]
        assert len(completed) == 1, (
            f"{pid} must have exactly one COMPLETED attempt, got {len(completed)}"
        )

    baseline = comparable_manifest(run_to_completion(build_fresh(), "DOC-11"))
    assert comparable_manifest(detail) == baseline


def test_concurrent_publish_only_one_winner():
    container = build_fresh()
    container.jobs.submit_job("DOC-12")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]
    w = container.build_worker("sole")
    w.run_job(job_id)
    detail = container.jobs.get_job_detail(job_id)
    assert detail["manifest"] is not None

    outcomes = []
    barrier = threading.Barrier(10)
    lock = threading.Lock()

    def concurrent_publish():
        barrier.wait()
        ctx = ProcessingContext(
            job_id=job_id,
            document_id="DOC-12",
            redaction_version="R2",
            worker_id=f"pub-{threading.get_ident()}",
        )
        result = container.publisher.try_publish(ctx)
        with lock:
            outcomes.append(result)

    threads = [threading.Thread(target=concurrent_publish) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert sum(1 for o in outcomes if o) == 0, (
        "publish after manifest exists must return False for all concurrent callers"
    )
    assert len(container.repo.list_manifests(job_id)) == 1


def test_complete_page_atomicity_prevents_orphaned_completion():
    container = build_fresh()
    container.jobs.submit_job("DOC-12")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    worker = container.build_worker("w-atomic")
    page = container.repo.claim_next_page(
        job_id, "w-atomic", container.clock.now_iso(), "2999-01-01T00:00:00+00:00"
    )
    assert page is not None
    assert page["page_id"] == "P-12-1"

    artifact_row = {
        "page_id": "P-12-1",
        "document_id": "DOC-12",
        "job_id": job_id,
        "order_index": 0,
        "title": "test",
        "blocks_json": "[]",
        "raw_blocks_json": "[]",
        "matched_types_json": "[]",
        "input_hash": "deadbeef",
        "missing_alt_text_json": "[]",
        "redaction_version": "R2",
        "content_hash": "fakehash",
        "storage_key": "artifacts/test",
    }

    ok_wrong_owner = container.repo.complete_page(
        job_id, "P-12-1", artifact_row,
        owner="imposter", attempt_id=page["current_attempt_id"],
        completed_at=container.clock.now_iso(),
    )
    assert ok_wrong_owner is False, "wrong owner must not complete the page"

    ok_wrong_attempt = container.repo.complete_page(
        job_id, "P-12-1", artifact_row,
        owner="w-atomic", attempt_id="P-12-1-attempt-999",
        completed_at=container.clock.now_iso(),
    )
    assert ok_wrong_attempt is False, "wrong attempt id must not complete the page"

    page_after = container.repo.get_page(job_id, "P-12-1")
    assert page_after["status"] == "PROCESSING"
    assert page_after["lease_owner"] == "w-atomic"
    assert container.repo.get_artifact("P-12-1", "R2") is None, (
        "failed atomic complete must not leave an artifact row"
    )

    ok = container.repo.complete_page(
        job_id, "P-12-1", artifact_row,
        owner="w-atomic", attempt_id=page["current_attempt_id"],
        completed_at=container.clock.now_iso(),
    )
    assert ok is True
    final_page = container.repo.get_page(job_id, "P-12-1")
    assert final_page["status"] == "COMPLETED"
    assert final_page["artifact_hash"] == "fakehash"
    assert final_page["lease_owner"] is None
    assert container.repo.get_artifact("P-12-1", "R2") is not None

    ok_idempotent = container.repo.complete_page(
        job_id, "P-12-1", artifact_row,
        owner="w-atomic", attempt_id=page["current_attempt_id"],
        completed_at=container.clock.now_iso(),
    )
    assert ok_idempotent is False, "second complete after lease release must fail"


def test_lease_renewal_failure_aborts_late_write():
    container = build_fresh()
    container.jobs.submit_job("DOC-12")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    blocked = threading.Event()
    release = threading.Event()

    def block_after_artifact(page_id, attempt_id):
        if page_id == "P-12-1":
            blocked.set()
            release.wait()

    container.processor.before_page_finalize = block_after_artifact

    worker_a = container.build_worker("w-A", disable_renewal=True)
    from app.application.worker import LeaseConfig
    worker_a.lease_config = LeaseConfig(duration_seconds=3600)

    outcome = {}
    done = threading.Event()

    def run_a():
        outcome["result"] = worker_a.run_job(job_id)
        done.set()

    t = threading.Thread(target=run_a)
    t.start()
    assert blocked.wait(timeout=3.0)

    container.repo.update_page(
        job_id, "P-12-1",
        {"lease_expires_at": "2000-01-01T00:00:00+00:00"},
    )

    worker_b = container.build_worker("w-B")
    worker_b.lease_config = LeaseConfig(duration_seconds=3600)
    claimed = container.repo.claim_next_page(
        job_id, "w-B", container.clock.now_iso(), "2999-01-01T00:00:00+00:00"
    )
    assert claimed is not None
    assert claimed["lease_owner"] == "w-B"

    release.set()
    assert done.wait(timeout=5.0)

    ctx_b = ProcessingContext(
        job_id=job_id, document_id="DOC-12",
        redaction_version="R2", worker_id="w-B",
    )
    page_b = container.repo.get_page(job_id, "P-12-1")
    artifact = container.processor.process_page(ctx_b, page_b)
    assert artifact is not None

    published = container.publisher.try_publish(ctx_b)
    assert published is True

    artifacts = container.repo.list_artifacts(job_id, "R2")
    assert len(artifacts) == 1
    assert artifacts[0]["page_id"] == "P-12-1"


def test_cancel_during_concurrent_processing_never_publishes():
    container = build_fresh()
    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    in_ocr = threading.Event()
    release_ocr = threading.Event()

    def block_ocr(page_id, attempt_id):
        if page_id == "P-11-2":
            in_ocr.set()
            release_ocr.wait()

    container.processor.before_page_finalize = block_ocr

    worker = container.build_worker("w-cancel")
    result = {}
    done = threading.Event()

    def run():
        result["out"] = worker.run_job(job_id)
        done.set()

    t = threading.Thread(target=run)
    t.start()
    assert in_ocr.wait(timeout=3.0)

    cancel_results = []
    for _ in range(5):
        cancel_results.append(container.jobs.cancel_job(job_id))
        time.sleep(0.005)

    release_ocr.set()
    assert done.wait(timeout=5.0)
    assert result["out"] == "CANCELLED"

    detail = container.jobs.get_job_detail(job_id)
    assert detail["job"]["status"] == "CANCELLED"
    assert detail["manifest"] is None
    assert container.repo.list_manifests(job_id) == []


def test_repeated_claim_expiry_cycle_does_not_duplicate_artifacts():
    container = build_fresh()
    container.jobs.submit_job("DOC-12")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    for cycle in range(5):
        page = container.repo.claim_next_page(
            job_id, f"worker-{cycle}", container.clock.now_iso(),
            "2999-01-01T00:00:00+00:00",
        )
        assert page is not None
        assert page["page_id"] == "P-12-1"
        container.repo.update_page(
            job_id, "P-12-1",
            {"lease_expires_at": "2000-01-01T00:00:00+00:00"},
        )

    page = container.repo.claim_next_page(
        job_id, "final-worker", container.clock.now_iso(),
        "2999-01-01T00:00:00+00:00",
    )
    assert page is not None
    assert page["claim_count"] == 6

    worker = container.build_worker("final-worker")
    ctx = ProcessingContext(
        job_id=job_id, document_id="DOC-12",
        redaction_version="R2", worker_id="final-worker",
    )
    artifact = container.processor.process_page(ctx, page)
    assert artifact is not None
    container.publisher.try_publish(ctx)

    artifacts = container.repo.list_artifacts(job_id, "R2")
    assert len(artifacts) == 1
    attempts = container.repo.list_attempts(job_id, "P-12-1")
    completed = [a for a in attempts if a["status"] == "COMPLETED"]
    assert len(completed) == 1
    assert completed[0]["worker_id"] == "final-worker"

    superseded = [a for a in attempts if a["status"] == "SUPERSEDED"]
    assert len(superseded) == 5
