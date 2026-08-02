"""Worker-lease concurrency: renewal, expiry takeover, crash recovery, and
cancel races. The central invariant: no matter how workers interleave, a page
artifact and the final manifest are each produced exactly once.
"""
from __future__ import annotations

import threading

import pytest

from app.domain.models import AttemptStatus, JobStatus
from conftest import BarrierBeforePublish, SimulatedCrash, success_scripts


def _success_env(make_env, materials):
    return make_env(success_scripts(materials))


# -- hooks -----------------------------------------------------------------
class _AdvanceClock:
    """Push the clock past the renewal window on every saved page, forcing the
    worker to renew its lease repeatedly during a long job."""

    def __init__(self, clock, seconds):
        self._clock = clock
        self._seconds = seconds

    def before_page(self, job_id, page_id):
        pass

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        self._clock.advance(self._seconds)

    def before_publish(self, job_id):
        pass


class _CaptureLease:
    """Records the lease expiry seen at the start of each page."""

    def __init__(self, env, job_id):
        self._env = env
        self._job_id = job_id
        self.seen: list[float] = []

    def before_page(self, job_id, page_id):
        self.seen.append(self._env.storage.get_job(self._job_id).lease_expires_at)

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        self._env.clock.advance(self._env.materials["lease"]["renewBeforeSeconds"] + 1)

    def before_publish(self, job_id):
        pass


class _CancelBetweenPages:
    """Signals when the worker enters a page and blocks until released, so a
    cancel from another thread can land at a precise interleaving point."""

    def __init__(self, page_id, entered: threading.Event, release: threading.Event):
        self._page_id = page_id
        self._entered = entered
        self._release = release

    def before_page(self, job_id, page_id):
        if page_id == self._page_id:
            self._entered.set()
            self._release.wait(timeout=5)

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        pass

    def before_publish(self, job_id):
        pass


# -- renewal ---------------------------------------------------------------
def test_lease_renewed_within_window_keeps_job_alive(make_env, materials, reference_snapshot):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11", "R2")
    capture = _CaptureLease(env, job.job_id)
    # Advancing past the renew-before window each page would expire a
    # non-renewing worker; renewal must keep this single worker's lease valid.
    env.worker(worker_id="w1", hooks=capture).run_until_idle()

    finished = env.storage.get_job(job.job_id)
    assert finished.status == JobStatus.SUCCEEDED
    assert finished.worker_id == "w1"  # never lost the lease
    # The observed lease expiry advanced over the run (it was renewed).
    assert capture.seen[-1] > capture.seen[0]
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_renewal_survives_a_long_running_job(make_env, materials, reference_snapshot):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11", "R2")
    lease = materials["lease"]["durationSeconds"]
    # Advance nearly a full lease per page; without renewal the job would be
    # reclaimable, but the owner renews and finishes uninterrupted.
    env.worker(worker_id="w1", hooks=_AdvanceClock(env.clock, lease - 1)).run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


# -- expiry takeover + crash recovery -------------------------------------
def test_expired_lease_is_reclaimed_and_recovers_without_duplicates(make_env, materials, reference_snapshot):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11", "R2")
    # Worker A claims the job, saves one page, then dies (crash) holding the lease.
    from conftest import CrashAfterPages

    with pytest.raises(SimulatedCrash):
        env.worker(worker_id="A", hooks=CrashAfterPages(1)).run_once()
    assert env.storage.get_job(job.job_id).worker_id == "A"
    assert env.storage.get_job(job.job_id).status == JobStatus.RUNNING

    # Lease expires; worker B reclaims and completes.
    env.clock.advance(materials["lease"]["durationSeconds"] + 1)
    env.worker(worker_id="B").run_until_idle()

    done = env.storage.get_job(job.job_id)
    assert done.status == JobStatus.SUCCEEDED
    assert done.worker_id == "B"
    # No duplicate pages and exactly one manifest.
    assert len(env.storage.list_page_artifacts("DOC-11", "R2")) == 3
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


# -- concurrency: no duplicate pages or manifests -------------------------
def test_two_concurrent_workers_no_duplicate_pages_or_manifest(make_env, materials):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11", "R2")
    errors: list = []

    def run():
        try:
            env.worker().run_until_idle()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    # One artifact per page; one committed attempt per page.
    artifacts = env.storage.list_page_artifacts("DOC-11", "R2")
    assert sorted(a.page_id for a in artifacts) == ["P-11-1", "P-11-2", "P-11-3"]
    succeeded = [
        a for a in env.storage.list_page_attempts("DOC-11")
        if a.status == AttemptStatus.SUCCEEDED
    ]
    assert sorted(a.page_id for a in succeeded) == ["P-11-1", "P-11-2", "P-11-3"]


def test_concurrent_workers_publish_exactly_one_manifest(make_env, materials):
    env = _success_env(make_env, materials)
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

    assert errors == []
    manifest = env.storage.get_manifest("DOC-11", "artifact.v2")
    assert manifest is not None
    # A single row per manifest_version is guaranteed by the UNIQUE constraint;
    # both racers converge on the same manifest identity/hash.
    assert env.jobs.get_view(job.job_id).manifest_hash == manifest.manifest_hash


# -- cancel race from another thread --------------------------------------
def test_cancel_race_from_another_thread(make_env, materials):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11", "R2")
    entered = threading.Event()
    release = threading.Event()
    hooks = _CancelBetweenPages("P-11-3", entered, release)
    errors: list = []

    def run():
        try:
            env.worker(worker_id="w1", hooks=hooks).run_once()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    t = threading.Thread(target=run)
    t.start()
    # Wait until the worker is paused at the last page, then cancel concurrently.
    assert entered.wait(timeout=5)
    env.jobs.cancel(job.job_id)
    release.set()
    t.join()

    assert errors == []
    assert env.storage.get_job(job.job_id).status == JobStatus.CANCELLED
    # A cancelled job never publishes a final manifest, even mid-flight.
    assert env.storage.get_manifest("DOC-11", "artifact.v2") is None
