"""Page-attempt ledger: OCR timeout on P-11-2, lease fencing, late writes.

Every page attempt records attemptId / inputHash / owning worker. Late
write-backs are rejected by lease or input-hash fencing; recovered runs
stay byte-identical to a single-worker fault-free run (reference snapshot).
"""

from __future__ import annotations

import pytest

from app.adapters.fakes import FakeOcr
from app.domain.models import AttemptStatus, JobStatus, PageAttempt
from app.domain.ports import NoopWorkerHooks
from app.domain.structuring import build_page_artifact, page_input_hash

from conftest import (
    CrashAfterPages,
    CrashOnAttemptStart,
    SimulatedCrash,
    success_scripts,
)


def _page(env, document_id: str, page_id: str):
    document = env.storage.get_document(document_id)
    return next(p for p in document.pages if p.page_id == page_id)


def _dirty_artifact(env, page_id: str):
    """An artifact a zombie worker might try to write late (wrong content)."""
    return build_page_artifact(
        "DOC-11", _page(env, "DOC-11", page_id), "迟到的脏数据",
        raw_text="迟到的脏数据", redaction_version="R2",
    )


def _attempts_for(env, page_id: str):
    return [a for a in env.storage.list_page_attempts("DOC-11") if a.page_id == page_id]


def test_p11_2_ocr_timeout_recorded_and_retry_matches_reference(env, reference_snapshot):
    job = env.submit("DOC-11")
    env.worker().run_until_idle()  # OCR attempt1 on P-11-2 times out
    assert env.storage.get_job(job.job_id).status is JobStatus.FAILED

    first_run = _attempts_for(env, "P-11-2")
    assert len(first_run) == 1
    failed_attempt = first_run[0]
    assert failed_attempt.status is AttemptStatus.FAILED
    assert "OCR timed out" in failed_attempt.error
    # the ledger carries identity, ownership and input hash
    assert failed_attempt.attempt_id.startswith("att-")
    assert failed_attempt.worker_id == "worker-1"
    assert failed_attempt.job_run_epoch == 1
    assert len(failed_attempt.input_hash) == 64
    assert failed_attempt.ordinal == 1
    # earlier pages succeeded and are recorded the same way
    assert [a.status for a in _attempts_for(env, "P-11-1")] == [AttemptStatus.SUCCEEDED]

    env.jobs.retry(job.job_id)
    env.worker().run_until_idle()  # OCR attempt2 succeeds

    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED
    attempts = _attempts_for(env, "P-11-2")
    assert [(a.ordinal, a.status) for a in attempts] == [
        (1, AttemptStatus.FAILED),
        (2, AttemptStatus.SUCCEEDED),
    ]
    # a new run epoch means a new input hash for the same page
    assert attempts[0].input_hash != attempts[1].input_hash
    # the retried page was not regenerated from scratch twice: one artifact
    assert len([a for a in env.storage.list_page_artifacts("DOC-11") if a.page_id == "P-11-2"]) == 1
    # final output identical to a fault-free single-worker run
    assert env.snapshot("DOC-11") == reference_snapshot


def test_takeover_after_artifact_write_skips_page_and_rejects_late_write(
    make_env, materials, reference_snapshot
):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")

    # worker A writes P-11-1 and P-11-2 artifacts, then stalls (times out)
    with pytest.raises(SimulatedCrash):
        env.worker("worker-a", hooks=CrashAfterPages(2)).run_once()
    written = env.storage.get_page_artifact("DOC-11", "P-11-2")
    assert written is not None

    # worker B takes over after the lease expires
    env.clock.advance(31)
    env.worker("worker-b").run_until_idle()
    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED

    # B never regenerated the successful page: still a single attempt by A
    takeover_attempts = _attempts_for(env, "P-11-2")
    assert [(a.worker_id, a.status) for a in takeover_attempts] == [
        ("worker-a", AttemptStatus.SUCCEEDED)
    ]
    artifacts = env.storage.list_page_artifacts("DOC-11")
    assert len(artifacts) == 3
    assert env.snapshot("DOC-11") == reference_snapshot

    # A wakes up and tries a late write-back of the same attempt
    attempt = takeover_attempts[0]
    outcome = env.storage.complete_page_attempt(
        attempt.attempt_id, "worker-a", attempt.input_hash, _dirty_artifact(env, "P-11-2"), env.clock.now()
    )
    assert outcome.status == "REJECTED"
    assert outcome.reason == "ATTEMPT_CLOSED"
    # a late failure report is refused too
    late_fail = env.storage.fail_page_attempt(
        attempt.attempt_id, "worker-a", attempt.input_hash, "late OCR timeout", env.clock.now()
    )
    assert late_fail.status == "REJECTED"
    assert late_fail.reason == "ATTEMPT_CLOSED"
    # stored artifact and manifest are untouched
    assert env.storage.get_page_artifact("DOC-11", "P-11-2").content_hash == written.content_hash
    assert env.snapshot("DOC-11") == reference_snapshot


def test_stalled_mid_page_takeover_and_late_completion_rejected_by_lease(
    make_env, materials, reference_snapshot
):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")

    # worker A stalls during P-11-2: attempt STARTED, no artifact written
    with pytest.raises(SimulatedCrash):
        env.worker("worker-a", hooks=CrashOnAttemptStart("P-11-2")).run_once()
    (stalled,) = _attempts_for(env, "P-11-2")
    assert stalled.status is AttemptStatus.STARTED
    assert stalled.worker_id == "worker-a"
    assert env.storage.get_page_artifact("DOC-11", "P-11-2") is None

    # worker B takes over and redoes exactly that page
    env.clock.advance(31)
    env.worker("worker-b").run_until_idle()
    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED
    legit = env.storage.get_page_artifact("DOC-11", "P-11-2")

    # A finally finishes its OCR and tries to complete the stalled attempt
    outcome = env.storage.complete_page_attempt(
        stalled.attempt_id, "worker-a", stalled.input_hash, _dirty_artifact(env, "P-11-2"), env.clock.now()
    )
    assert outcome.status == "REJECTED"
    assert outcome.reason == "LEASE_LOST"

    # the refusal is recorded in the ledger; the stored artifact is B's
    attempts = _attempts_for(env, "P-11-2")
    assert [(a.worker_id, a.status) for a in attempts] == [
        ("worker-a", AttemptStatus.REJECTED),
        ("worker-b", AttemptStatus.SUCCEEDED),
    ]
    assert attempts[0].error == "LEASE_LOST"
    assert attempts[0].input_hash != attempts[1].input_hash  # epoch fencing
    assert env.storage.get_page_artifact("DOC-11", "P-11-2").content_hash == legit.content_hash
    assert len(env.storage.list_page_artifacts("DOC-11")) == 3
    assert env.snapshot("DOC-11") == reference_snapshot


class _LateStaleWrite(NoopWorkerHooks):
    """During run 2, replays the completion of the stalled run-1 attempt."""

    def __init__(self, storage, stalled_attempt, artifact, clock) -> None:
        self._storage = storage
        self._stalled = stalled_attempt
        self._artifact = artifact
        self._clock = clock
        self.outcome = None

    def after_attempt_started(self, job, attempt) -> None:
        if attempt.page_id == self._stalled.page_id and self.outcome is None:
            self.outcome = self._storage.complete_page_attempt(
                self._stalled.attempt_id,
                self._stalled.worker_id,
                self._stalled.input_hash,
                self._artifact,
                self._clock.now(),
            )


def test_stale_input_rejected_when_same_worker_reclaims(make_env, materials, reference_snapshot):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")

    with pytest.raises(SimulatedCrash):
        env.worker("worker-a", hooks=CrashOnAttemptStart("P-11-2")).run_once()
    (stalled,) = _attempts_for(env, "P-11-2")

    # the lease expires and the SAME worker re-claims: lease and owner look
    # valid again, but the job run epoch moved on
    env.clock.advance(31)
    hooks = _LateStaleWrite(env.storage, stalled, _dirty_artifact(env, "P-11-2"), env.clock)
    env.worker("worker-a", hooks=hooks).run_until_idle()

    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED
    assert hooks.outcome is not None
    assert hooks.outcome.status == "REJECTED"
    assert hooks.outcome.reason == "STALE_INPUT"

    attempts = _attempts_for(env, "P-11-2")
    assert [(a.job_run_epoch, a.status) for a in attempts] == [
        (1, AttemptStatus.REJECTED),
        (2, AttemptStatus.SUCCEEDED),
    ]
    # only the fresh attempt's artifact was stored
    assert len(env.storage.list_page_artifacts("DOC-11")) == 3
    assert env.snapshot("DOC-11") == reference_snapshot


def test_input_hash_mismatch_rejected_before_any_write(env):
    job = env.submit("DOC-11")
    claimed = env.storage.claim_next_job("worker-a", env.clock.now(), 30.0)
    page = _page(env, "DOC-11", "P-11-1")
    real_hash = page_input_hash(job.job_id, claimed.attempts, "DOC-11", page, "R2")
    attempt = env.storage.begin_page_attempt(
        PageAttempt(
            attempt_id="att-manual-1",
            job_id=job.job_id,
            document_id="DOC-11",
            page_id=page.page_id,
            worker_id="worker-a",
            ordinal=0,
            job_run_epoch=claimed.attempts,
            input_hash=real_hash,
            status=AttemptStatus.STARTED,
            error=None,
            started_at=env.clock.now(),
            finished_at=None,
        ),
        env.clock.now(),
    )
    assert attempt is not None and attempt.ordinal == 1

    outcome = env.storage.complete_page_attempt(
        attempt.attempt_id, "worker-a", "bogus-input-hash", _dirty_artifact(env, "P-11-1"), env.clock.now()
    )
    assert outcome.status == "REJECTED"
    assert outcome.reason == "INPUT_MISMATCH"
    # rejected before the artifact write
    assert env.storage.get_page_artifact("DOC-11", "P-11-1") is None
    assert _attempts_for(env, "P-11-1")[0].status is AttemptStatus.REJECTED


def test_begin_attempt_fenced_by_lease(env):
    job = env.submit("DOC-11")
    page = _page(env, "DOC-11", "P-11-1")
    attempt = PageAttempt(
        attempt_id="att-no-lease",
        job_id=job.job_id,
        document_id="DOC-11",
        page_id=page.page_id,
        worker_id="worker-a",
        ordinal=0,
        job_run_epoch=1,
        input_hash="h",
        status=AttemptStatus.STARTED,
        error=None,
        started_at=env.clock.now(),
        finished_at=None,
    )
    # the job is still QUEUED — nobody holds a lease, so no attempt may begin
    assert env.storage.begin_page_attempt(attempt, env.clock.now()) is None
    assert env.storage.list_page_attempts("DOC-11") == []
