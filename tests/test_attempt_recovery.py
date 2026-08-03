from __future__ import annotations

import threading

import pytest

from app.application.worker import LeaseConfig
from app.domain.exceptions import AttemptSupersededError
from tests.conftest import build_fresh, comparable_manifest, run_to_completion


LONG_LEASE = LeaseConfig(duration_seconds=3600, renew_before_seconds=10)


def _fresh_container():
    from app.api.container import build_container

    return build_container(db_path=":memory:")


def test_p11_2_lease_expiry_takeover_and_late_write_rejected():
    baseline = comparable_manifest(run_to_completion(_fresh_container(), "DOC-11"))
    baseline_hashes = {p["pageId"]: p["artifactHash"] for p in baseline["pages"]}

    container = _fresh_container()
    container.jobs.submit_job("DOC-11")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]

    a_blocked = threading.Event()
    release_a = threading.Event()
    a_finished = threading.Event()
    a_outcome: dict = {}

    def block_worker_a_after_artifact(page_id: str, attempt_id: str) -> None:
        if page_id == "P-11-2" and attempt_id == "P-11-2-attempt-1":
            a_blocked.set()
            release_a.wait()

    container.processor.before_page_finalize = block_worker_a_after_artifact

    worker_a = container.build_worker("worker-A", disable_renewal=True)
    worker_a.lease_config = LONG_LEASE

    def run_a() -> None:
        try:
            a_outcome["result"] = worker_a.run_job(job_id)
        except Exception as exc:
            a_outcome["error"] = exc
        finally:
            a_finished.set()

    t_a = threading.Thread(target=run_a, name="worker-A", daemon=True)
    t_a.start()

    assert a_blocked.wait(timeout=3.0), "worker A never reached the P-11-2 finalize hook"

    page = container.repo.get_page(job_id, "P-11-2")
    assert page is not None
    assert page["lease_owner"] == "worker-A"
    assert page["current_attempt_id"] == "P-11-2-attempt-1"
    assert page["status"] == "PROCESSING"

    a_attempts = container.repo.list_attempts(job_id, "P-11-2")
    assert len(a_attempts) == 1
    assert a_attempts[0]["attempt_id"] == "P-11-2-attempt-1"
    assert a_attempts[0]["worker_id"] == "worker-A"
    assert a_attempts[0]["status"] == "STARTED"
    assert a_attempts[0]["input_hash"] is not None
    a_input_hash = a_attempts[0]["input_hash"]

    stored_keys = [
        k for k in container.storage.artifacts if "/P-11-2/" in k
    ]
    assert len(stored_keys) == 1, "A must have stored the P-11-2 artifact before hanging"
    assert container.repo.get_artifact("P-11-2", "R2") is None, (
        "A must not have published the P-11-2 artifact row before lease loss"
    )

    container.repo.update_page(
        job_id,
        "P-11-2",
        {"lease_expires_at": "2000-01-01T00:00:00+00:00"},
    )

    worker_b = container.build_worker("worker-B")
    worker_b.lease_config = LONG_LEASE
    b_result = worker_b.run_job(job_id)
    assert b_result == "COMPLETED"

    release_a.set()
    assert a_finished.wait(timeout=3.0), "worker A never finished after release"
    t_a.join(timeout=3.0)
    assert "error" not in a_outcome, f"worker A raised unexpectedly: {a_outcome.get('error')}"
    assert a_outcome["result"] == "COMPLETED"

    detail = container.jobs.get_job_detail(job_id)
    assert detail["job"]["status"] == "COMPLETED"
    assert detail["manifest"] is not None

    attempts = container.repo.list_attempts(job_id, "P-11-2")
    by_id = {a["attempt_id"]: a for a in attempts}
    assert "P-11-2-attempt-1" in by_id
    assert "P-11-2-attempt-2" in by_id
    a_att = by_id["P-11-2-attempt-1"]
    b_att = by_id["P-11-2-attempt-2"]
    assert a_att["worker_id"] == "worker-A"
    assert b_att["worker_id"] == "worker-B"
    assert a_att["status"] == "REJECTED"
    assert b_att["status"] == "COMPLETED"
    assert a_att["input_hash"] == a_input_hash
    assert b_att["input_hash"] == a_input_hash, (
        "input hash must be deterministic across takeover attempts"
    )
    assert b_att["content_hash"] == baseline_hashes["P-11-2"]

    final_page = container.repo.get_page(job_id, "P-11-2")
    assert final_page["claim_count"] == 2
    assert final_page["current_attempt_id"] == "P-11-2-attempt-2"
    assert final_page["lease_owner"] is None
    assert final_page["artifact_hash"] == baseline_hashes["P-11-2"]

    artifacts = container.repo.list_artifacts(job_id)
    by_page = {art["page_id"]: art for art in artifacts}
    assert len(by_page) == 3
    assert set(by_page.keys()) == {"P-11-1", "P-11-2", "P-11-3"}
    for pid, art in by_page.items():
        assert art["content_hash"] == baseline_hashes[pid], (
            f"{pid} hash diverged from baseline after takeover"
        )

    p11_2_storage_keys = [
        k for k in container.storage.artifacts if "/P-11-2/" in k
    ]
    assert len(p11_2_storage_keys) == 1, (
        "content-addressed storage must not duplicate the P-11-2 artifact"
    )

    fence_rejected = container.repo.update_page(
        job_id,
        "P-11-2",
        {"artifact_hash": "A-LATE-WRITE-HASH"},
        expect_owner="worker-A",
        expect_attempt_id="P-11-2-attempt-1",
    )
    assert fence_rejected is False, (
        "A late write must be rejected by the lease/attempt fencing token"
    )
    assert container.repo.get_artifact("P-11-2", "R2")["content_hash"] == baseline_hashes["P-11-2"]

    recovered_manifest = comparable_manifest(detail)
    assert recovered_manifest == baseline, (
        "page order, artifact hashes, redaction version, and missing-alt-text "
        "must be identical to a single-worker fault-free run"
    )

    manifests = list(container.storage.manifests.keys())
    assert len(manifests) == 1, "exactly one immutable final manifest must be published"


def test_attempt_input_hash_rejects_stale_input():
    from app.domain.entities import ImageBlock, PageContent
    from app.domain.services import compute_input_hash

    c1 = PageContent(
        page_id="P-X",
        text_blocks=[],
        image_blocks=[ImageBlock(block_id="img-1", reference="scan://v1", alt_text=None)],
    )
    c2 = PageContent(
        page_id="P-X",
        text_blocks=[],
        image_blocks=[ImageBlock(block_id="img-1", reference="scan://v2", alt_text=None)],
    )
    h1 = compute_input_hash("P-X", "SCAN", c1)
    h2 = compute_input_hash("P-X", "SCAN", c2)
    assert h1 != h2

    c1_again = PageContent(
        page_id="P-X",
        text_blocks=[],
        image_blocks=[ImageBlock(block_id="img-1", reference="scan://v1", alt_text=None)],
    )
    assert compute_input_hash("P-X", "SCAN", c1_again) == h1
