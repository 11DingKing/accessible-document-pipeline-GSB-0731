"""Leases: expiry takeover, zombie-worker safety, concurrent workers."""

from __future__ import annotations

import threading

from app.adapters.fakes import FakeOcr
from app.domain.models import JobStatus

from conftest import BarrierBeforePublish, TakeoverAfterFirstPage, success_scripts


def test_lease_expiry_lets_second_worker_take_over(make_env, materials, reference_snapshot):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")

    # worker-a stalls after page 1; its lease expires; worker-b takes over
    hooks = TakeoverAfterFirstPage(env, takeover_worker_id="worker-b")
    assert env.worker("worker-a", hooks=hooks).run_once() is True

    job_after = env.storage.get_job(job.job_id)
    assert job_after.status is JobStatus.SUCCEEDED
    assert job_after.worker_id == "worker-b"

    # the zombie worker can no longer renew or fail the job
    assert env.storage.renew_lease(job.job_id, "worker-a", env.clock.now() + 30) is False
    assert env.storage.mark_job_failed(job.job_id, "worker-a", "late failure", env.clock.now()) is False

    # exactly one manifest, output identical to a fault-free run
    assert env.snapshot("DOC-11") == reference_snapshot


def test_claim_skips_jobs_with_valid_lease(make_env, materials):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job = env.submit("DOC-11")

    claimed = env.storage.claim_next_job("worker-a", env.clock.now(), 30.0)
    assert claimed is not None and claimed.job_id == job.job_id
    # lease is valid: nobody else can claim it
    assert env.storage.claim_next_job("worker-b", env.clock.now(), 30.0) is None
    # after expiry: worker-b takes over
    env.clock.advance(31)
    taken = env.storage.claim_next_job("worker-b", env.clock.now(), 30.0)
    assert taken is not None and taken.worker_id == "worker-b"


def test_two_workers_same_document_publish_one_manifest(make_env, materials, reference_snapshot):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    job_a = env.submit("DOC-11")
    job_b = env.submit("DOC-11")

    barrier = threading.Barrier(2)
    errors: list[BaseException] = []

    def run(worker_id: str) -> None:
        try:
            env.worker(worker_id, hooks=BarrierBeforePublish(barrier)).run_until_idle()
        except BaseException as exc:  # noqa: BLE001 - collected for assertion
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(f"wt-{i}",)) for i in (1, 2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors
    assert env.storage.get_job(job_a.job_id).status is JobStatus.SUCCEEDED
    assert env.storage.get_job(job_b.job_id).status is JobStatus.SUCCEEDED
    # one immutable manifest, adopted by the second publisher
    manifest = env.storage.get_manifest("DOC-11")
    assert env.jobs.get_view(job_a.job_id).manifest_hash == manifest.manifest_hash
    assert env.jobs.get_view(job_b.job_id).manifest_hash == manifest.manifest_hash
    assert env.snapshot("DOC-11") == reference_snapshot
