"""Cancellation: queued, mid-run, publish race; cancelled never publishes."""

from __future__ import annotations

import pytest

from app.adapters.fakes import FakeOcr
from app.domain.exceptions import InvalidJobState
from app.domain.models import JobStatus

from conftest import CancelAfterFirstPage, CancelBeforePublish, success_scripts


def test_cancel_queued_job(env):
    job = env.submit("DOC-11")
    env.jobs.cancel(job.job_id)

    assert env.worker().run_until_idle() == 0  # never claimed
    assert env.storage.list_page_artifacts("DOC-11") == []
    assert env.storage.get_manifest("DOC-11") is None
    assert env.storage.get_job(job.job_id).status is JobStatus.CANCELLED


def test_cancel_mid_run_stops_before_publish(env):
    job = env.submit("DOC-11")
    hooks = CancelAfterFirstPage(env.jobs, job.job_id)
    assert env.worker(hooks=hooks).run_once() is True

    assert env.storage.get_job(job.job_id).status is JobStatus.CANCELLED
    assert env.storage.get_manifest("DOC-11") is None
    # the completed page stays, but no further pages were processed
    assert [a.page_id for a in env.storage.list_page_artifacts("DOC-11")] == ["P-11-1"]
    # and the cancelled job is never picked up again
    assert env.worker().run_until_idle() == 0
    assert env.storage.get_manifest("DOC-11") is None


def test_cancel_during_publish_wins_the_race(make_env, materials):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")
    hooks = CancelBeforePublish(env.jobs, job.job_id)  # cancel lands inside the publish window
    assert env.worker(hooks=hooks).run_once() is True

    assert env.storage.get_job(job.job_id).status is JobStatus.CANCELLED
    # the invariant: a cancelled job never publishes a final manifest
    assert env.storage.get_manifest("DOC-11") is None
    # all page work was done, but re-running workers changes nothing
    assert len(env.storage.list_page_artifacts("DOC-11")) == 3
    assert env.worker().run_until_idle() == 0
    assert env.storage.get_manifest("DOC-11") is None


def test_cancel_after_success_is_rejected(make_env, materials):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")
    env.worker().run_until_idle()
    with pytest.raises(InvalidJobState):
        env.jobs.cancel(job.job_id)
    assert env.storage.get_manifest("DOC-11") is not None  # manifest untouched


def test_cancelled_job_cannot_be_retried(env):
    job = env.submit("DOC-11")
    env.jobs.cancel(job.job_id)
    with pytest.raises(InvalidJobState):
        env.jobs.retry(job.job_id)
    assert env.storage.get_job(job.job_id).status is JobStatus.CANCELLED
