"""Lease expiry, takeover, and two workers on the same document."""
from __future__ import annotations

import threading

from app.domain.models import AttemptStatus, JobStatus
from conftest import BarrierBeforePublish, TakeoverAfterFirstPage, success_scripts


def test_lease_expiry_lets_second_worker_take_over(make_env, materials, reference_snapshot):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    # w1 saves the first page, then the lease expires and w2 finishes the job.
    hooks = TakeoverAfterFirstPage(env, takeover_id="w2")
    env.worker(worker_id="w1", hooks=hooks).run_once()

    finished = env.storage.get_job(job.job_id)
    assert finished.status == JobStatus.SUCCEEDED
    assert finished.worker_id == "w2"
    # A stale renewal from the original worker must be refused.
    assert env.storage.renew_lease(job.job_id, "w1", env.clock.now(), 30) is False
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_claim_skips_jobs_with_valid_lease(make_env, materials):
    env = make_env(success_scripts(materials))
    env.submit("DOC-11", "R2")
    first = env.storage.claim_next_job("w1", env.clock.now(), 30)
    assert first is not None
    # A second worker sweeping immediately sees the live lease and gets nothing.
    second = env.storage.claim_next_job("w2", env.clock.now(), 30)
    assert second is None
    # After the lease lapses, the second worker can take over.
    env.clock.advance(31)
    taken = env.storage.claim_next_job("w2", env.clock.now(), 30)
    assert taken is not None and taken.worker_id == "w2"


def test_two_workers_same_document_publish_one_manifest(make_env, materials):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    barrier = threading.Barrier(2)
    errors: list = []

    def run():
        try:
            env.worker(hooks=BarrierBeforePublish(barrier)).run_until_idle()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    manifest = env.storage.get_manifest("DOC-11", "artifact.v2")
    assert manifest is not None
    # Exactly one manifest and one artifact per page, despite the race.
    artifacts = env.storage.list_page_artifacts("DOC-11", "R2")
    assert len(artifacts) == 3
