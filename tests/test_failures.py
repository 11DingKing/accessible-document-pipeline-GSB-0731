"""Failure orchestration: OCR timeout, partial success, crash recovery.

The final state after any fault + recovery must equal one fault-free run:
same page order, artifact hashes, redaction version and pending alt-text
list (asserted via the reference snapshot).
"""

from __future__ import annotations

import pytest

from app.adapters.fakes import FakeOcr
from app.domain.models import JobStatus

from conftest import CrashAfterPages, CrashBeforePublish, SimulatedCrash, success_scripts


def test_ocr_timeout_fails_job_and_retry_recovers(env, reference_snapshot):
    job = env.submit("DOC-11")
    assert env.worker().run_until_idle() == 1

    failed = env.storage.get_job(job.job_id)
    assert failed.status is JobStatus.FAILED
    assert "P-11-2" in failed.error
    assert failed.attempts == 1

    # partial progress survives the failure and is not re-generated
    assert [a.page_id for a in env.storage.list_page_artifacts("DOC-11")] == ["P-11-1"]
    assert env.storage.get_manifest("DOC-11") is None

    env.jobs.retry(job.job_id)
    env.worker().run_until_idle()  # OCR attempt2 succeeds

    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED
    assert env.snapshot("DOC-11") == reference_snapshot


def test_partial_page_success_is_kept_across_retries(env):
    job = env.submit("DOC-11")
    env.worker().run_until_idle()
    first = env.storage.get_page_artifact("DOC-11", "P-11-1")

    env.jobs.retry(job.job_id)
    env.worker().run_until_idle()

    again = env.storage.get_page_artifact("DOC-11", "P-11-1")
    assert again.content_hash == first.content_hash  # not regenerated


def test_crash_before_publish_recovers_without_duplicates(make_env, materials, reference_snapshot):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")

    with pytest.raises(SimulatedCrash):
        env.worker("worker-a", hooks=CrashBeforePublish()).run_once()

    # the crash left the job RUNNING; nothing was published
    crashed = env.storage.get_job(job.job_id)
    assert crashed.status is JobStatus.RUNNING
    assert env.storage.get_manifest("DOC-11") is None

    # a fresh worker takes over once the lease expires
    env.clock.advance(31)
    assert env.worker("worker-b").run_until_idle() == 1

    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED
    assert env.snapshot("DOC-11") == reference_snapshot


def test_crash_mid_document_recovers_with_identical_output(make_env, materials, reference_snapshot):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")

    with pytest.raises(SimulatedCrash):
        env.worker("worker-a", hooks=CrashAfterPages(2)).run_once()
    assert [a.page_id for a in env.storage.list_page_artifacts("DOC-11")] == ["P-11-1", "P-11-2"]

    env.clock.advance(31)
    env.worker("worker-b").run_until_idle()

    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED
    assert len(env.storage.list_page_artifacts("DOC-11")) == 3  # no duplicates
    assert env.snapshot("DOC-11") == reference_snapshot


def test_failed_job_is_not_picked_up_without_retry(env):
    env.submit("DOC-11")
    env.worker().run_until_idle()  # -> FAILED (OCR timeout)
    assert env.worker().run_until_idle() == 0  # stays FAILED until retried
