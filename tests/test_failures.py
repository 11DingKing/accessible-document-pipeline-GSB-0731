"""OCR timeouts, partial success, and crash-before-publish recovery."""
from __future__ import annotations

import pytest

from app.adapters.fakes import FakeOcr
from app.domain.models import JobStatus
from conftest import (
    CrashAfterPages,
    CrashBeforePublish,
    SimulatedCrash,
    success_scripts,
)


def test_ocr_timeout_fails_job_and_retry_recovers(env, materials, reference_snapshot):
    # DOC-11's P-11-2 times out on the first attempt (from materials).
    job = env.submit("DOC-11", "R2")
    worker = env.worker(worker_id="w1")
    worker.run_until_idle()

    failed = env.storage.get_job(job.job_id)
    assert failed.status == JobStatus.FAILED
    assert "OcrTimeout" in failed.error
    assert failed.attempts == 1
    assert env.storage.get_manifest("DOC-11", "artifact.v2") is None

    env.jobs.retry(job.job_id)
    env.worker(worker_id="w1").run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_partial_page_success_is_kept_across_retries(env):
    # P-11-1 (text) converts, then P-11-2 times out before P-11-3 is reached.
    # The already-committed P-11-1 artifact must survive the failure and be
    # reused on retry (not recomputed).
    job = env.submit("DOC-11", "R2")
    env.worker(worker_id="w1").run_until_idle()

    kept = env.storage.get_page_artifact("DOC-11", "P-11-1", "R2")
    assert kept is not None
    hash_before = kept.content_hash

    env.jobs.retry(job.job_id)
    env.worker(worker_id="w1").run_until_idle()
    after = env.storage.get_page_artifact("DOC-11", "P-11-1", "R2")
    assert after.content_hash == hash_before


def test_crash_before_publish_recovers_without_duplicates(make_env, materials, reference_snapshot):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    hooks = CrashBeforePublish()
    with pytest.raises(SimulatedCrash):
        env.worker(worker_id="w1", hooks=hooks).run_once()

    # Job is still RUNNING and no manifest exists yet.
    assert env.storage.get_job(job.job_id).status == JobStatus.RUNNING
    assert env.storage.get_manifest("DOC-11", "artifact.v2") is None

    # Lease expires; a fresh worker takes over and finishes.
    env.clock.advance(materials["lease"]["durationSeconds"] + 1)
    env.worker(worker_id="w2").run_until_idle()

    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_crash_mid_document_recovers_with_identical_output(make_env, materials, reference_snapshot):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    with pytest.raises(SimulatedCrash):
        env.worker(worker_id="w1", hooks=CrashAfterPages(1)).run_once()

    partial = env.storage.list_page_artifacts("DOC-11", "R2")
    assert len(partial) >= 1  # at least one page committed before the crash

    env.clock.advance(materials["lease"]["durationSeconds"] + 1)
    env.worker(worker_id="w2").run_until_idle()

    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    assert len(env.storage.list_page_artifacts("DOC-11", "R2")) == 3
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_failed_job_is_not_picked_up_without_retry(env):
    job = env.submit("DOC-11", "R2")
    env.worker(worker_id="w1").run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.FAILED
    # A second worker sweep must not resurrect a FAILED job.
    worked = env.worker(worker_id="w2").run_once()
    assert worked is False
    assert env.storage.get_job(job.job_id).status == JobStatus.FAILED
