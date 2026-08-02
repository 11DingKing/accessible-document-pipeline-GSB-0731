"""Cancellation semantics, including the cancel/publish race."""
from __future__ import annotations

import pytest

from app.domain.exceptions import InvalidJobState
from app.domain.models import JobStatus
from conftest import CancelAfterFirstPage, CancelBeforePublish, success_scripts


def test_cancel_queued_job(env):
    job = env.submit("DOC-11", "R2")
    env.jobs.cancel(job.job_id)
    worked = env.worker(worker_id="w1").run_once()
    assert worked is False  # cancelled job is never claimed
    assert env.storage.get_job(job.job_id).status == JobStatus.CANCELLED
    assert env.storage.list_page_artifacts("DOC-11", "R2") == ()
    assert env.storage.get_manifest("DOC-11", "artifact.v2") is None


def test_cancel_mid_run_stops_before_publish(make_env, materials):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    hooks = CancelAfterFirstPage(env.jobs, job.job_id)
    env.worker(worker_id="w1", hooks=hooks).run_once()
    assert env.storage.get_job(job.job_id).status == JobStatus.CANCELLED
    # Cancelled job never publishes a final manifest.
    assert env.storage.get_manifest("DOC-11", "artifact.v2") is None


def test_cancel_during_publish_wins_the_race(make_env, materials):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    hooks = CancelBeforePublish(env.jobs, job.job_id)
    env.worker(worker_id="w1", hooks=hooks).run_once()
    assert env.storage.get_job(job.job_id).status == JobStatus.CANCELLED
    assert env.storage.get_manifest("DOC-11", "artifact.v2") is None


def test_cancel_after_success_is_rejected(make_env, materials):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    env.worker(worker_id="w1").run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    with pytest.raises(InvalidJobState):
        env.jobs.cancel(job.job_id)
    assert env.storage.get_manifest("DOC-11", "artifact.v2") is not None


def test_cancelled_job_cannot_be_retried(env):
    job = env.submit("DOC-11", "R2")
    env.jobs.cancel(job.job_id)
    with pytest.raises(InvalidJobState):
        env.jobs.retry(job.job_id)
    assert env.storage.get_job(job.job_id).status == JobStatus.CANCELLED
