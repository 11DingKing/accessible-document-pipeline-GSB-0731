"""Page-attempt ledger and lease fencing on completion writes."""
from __future__ import annotations

import pytest

from app.domain.models import AttemptStatus, JobStatus, PageAttempt
from app.domain.structuring import build_page_artifact, page_input_hash
from conftest import CrashAfterPages, CrashOnAttemptStart, SimulatedCrash, success_scripts


def _page(env, document_id, page_id):
    document = env.storage.get_document(document_id)
    return next(p for p in document.pages if p.page_id == page_id)


def _dirty_artifact(env, document_id, page_id, version="R2"):
    """An artifact a zombie worker might try to write after losing its lease."""
    page = _page(env, document_id, page_id)
    return build_page_artifact(document_id, page, "STALE CONTENT", version)


def _attempts_for(env, document_id, page_id):
    return [a for a in env.storage.list_page_attempts(document_id) if a.page_id == page_id]


def test_p11_2_ocr_timeout_recorded_and_retry_matches_reference(env, reference_snapshot):
    job = env.submit("DOC-11", "R2")
    env.worker(worker_id="w1").run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.FAILED

    attempts = _attempts_for(env, "DOC-11", "P-11-2")
    assert len(attempts) == 1
    assert attempts[0].status == AttemptStatus.FAILED
    assert "OcrTimeout" in (attempts[0].error or "")
    assert attempts[0].job_run_epoch == 1

    env.jobs.retry(job.job_id)
    env.worker(worker_id="w1").run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_takeover_after_artifact_write_skips_page_and_rejects_late_write(make_env, materials, reference_snapshot):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    with pytest.raises(SimulatedCrash):
        env.worker(worker_id="w1", hooks=CrashAfterPages(1)).run_once()
    saved_page = env.storage.list_page_artifacts("DOC-11", "R2")[0].page_id

    env.clock.advance(materials["lease"]["durationSeconds"] + 1)
    env.worker(worker_id="w2").run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED

    # A late completion from the crashed worker's attempt is rejected by the fence.
    stale_attempt = next(
        a for a in _attempts_for(env, "DOC-11", saved_page) if a.worker_id == "w1"
    )
    outcome = env.storage.complete_page_attempt(
        stale_attempt.attempt_id,
        stale_attempt.input_hash,
        _dirty_artifact(env, "DOC-11", saved_page),
        env.clock.now(),
    )
    assert outcome.status == "REJECTED"
    # No duplicate or overwritten artifact.
    assert len(env.storage.list_page_artifacts("DOC-11", "R2")) == 3
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_stalled_mid_page_takeover_and_late_completion_rejected_by_lease(make_env, materials, reference_snapshot):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    with pytest.raises(SimulatedCrash):
        env.worker(worker_id="w1", hooks=CrashOnAttemptStart("P-11-1")).run_once()

    started = _attempts_for(env, "DOC-11", "P-11-1")
    assert started[0].status == AttemptStatus.STARTED
    assert started[0].worker_id == "w1"

    env.clock.advance(materials["lease"]["durationSeconds"] + 1)
    env.worker(worker_id="w2").run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED

    # The zombie w1 attempt tries to complete after losing the lease -> REJECTED.
    outcome = env.storage.complete_page_attempt(
        started[0].attempt_id,
        started[0].input_hash,
        _dirty_artifact(env, "DOC-11", "P-11-1"),
        env.clock.now(),
    )
    assert outcome.status == "REJECTED"
    assert outcome.reason in {"LEASE_LOST", "STALE_INPUT"}
    assert len(env.storage.list_page_artifacts("DOC-11", "R2")) == 3
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_input_hash_mismatch_rejected_before_any_write(env):
    job = env.submit("DOC-11", "R2")
    claimed = env.storage.claim_next_job("w1", env.clock.now(), 30)
    page = _page(env, "DOC-11", "P-11-1")
    correct_hash = page_input_hash(page, "R2", claimed.attempts)
    attempt = env.storage.begin_page_attempt(
        claimed.job_id, page.page_id, "w1", claimed.attempts, correct_hash, env.clock.now()
    )
    # Completing with a different input hash than the attempt was opened with.
    outcome = env.storage.complete_page_attempt(
        attempt.attempt_id, "some-other-hash", _dirty_artifact(env, "DOC-11", "P-11-1"), env.clock.now()
    )
    assert outcome.status == "REJECTED"
    assert outcome.reason == "INPUT_MISMATCH"
    assert env.storage.get_page_artifact("DOC-11", "P-11-1", "R2") is None


def test_begin_attempt_fenced_by_lease(env):
    job = env.submit("DOC-11", "R2")
    page = _page(env, "DOC-11", "P-11-1")
    # No lease held by "ghost": begin_page_attempt must refuse.
    with pytest.raises(Exception):
        env.storage.begin_page_attempt(
            job.job_id, page.page_id, "ghost", 0, "h", env.clock.now()
        )
    assert _attempts_for(env, "DOC-11", "P-11-1") == []
