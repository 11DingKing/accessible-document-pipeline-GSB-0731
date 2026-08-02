"""Leases under concurrency: renewal window, mid-page expiry, crash
takeover, cancel races — and the invariant that no pair of workers ever
duplicates a page artifact or a final manifest.
"""

from __future__ import annotations

import threading

from app.adapters.fakes import FakeOcr
from app.domain.models import AttemptStatus, JobStatus
from app.domain.ports import NoopWorkerHooks

from conftest import BarrierBeforePublish, success_scripts


class _AdvanceClock(NoopWorkerHooks):
    """Simulates elapsed processing time after each saved page."""

    def __init__(self, clock, seconds: float) -> None:
        self._clock = clock
        self._seconds = seconds

    def after_page_saved(self, job, artifact) -> None:
        self._clock.advance(self._seconds)


class _TakeoverDuringPage(NoopWorkerHooks):
    """Lets the lease expire mid-page and has worker B finish the job."""

    def __init__(self, env, page_id: str, takeover_id: str = "worker-b") -> None:
        self._env = env
        self._page_id = page_id
        self._takeover_id = takeover_id

    def after_attempt_started(self, job, attempt) -> None:
        if attempt.page_id == self._page_id:
            self._env.clock.advance(31)  # A's 30s lease lapses during OCR
            self._env.worker(self._takeover_id).run_until_idle()


class _BarrierPages(NoopWorkerHooks):
    """Locksteps two workers through every page boundary."""

    def __init__(self, barrier) -> None:
        self._barrier = barrier

    def before_page(self, job, page) -> None:
        self._barrier.wait(timeout=15)


class _CancelBetweenPages(NoopWorkerHooks):
    """Blocks inside the page loop until the main thread cancels the job."""

    def __init__(self, page_id: str, entered: threading.Event, release: threading.Event) -> None:
        self._page_id = page_id
        self._entered = entered
        self._release = release

    def before_page(self, job, page) -> None:
        if page.page_id == self._page_id:
            self._entered.set()
            self._release.wait(timeout=15)


def _success_env(make_env, materials):
    return make_env(ocr=FakeOcr(success_scripts(materials)))


def test_lease_renewed_only_within_window(make_env, materials):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11")
    leases: list[float] = []

    class CaptureAndAdvanceOnce(NoopWorkerHooks):
        fired = False

        def before_page(self, job, page) -> None:
            leases.append(env.storage.get_job(job.job_id).lease_expires_at)

        def after_page_saved(self, job, artifact) -> None:
            if not self.fired:
                self.fired = True
                env.clock.advance(25)  # t=1025, remaining lease 5s < window 10s

    env.worker("worker-a", hooks=CaptureAndAdvanceOnce()).run_until_idle()

    claimed_lease = 1000.0 + 30.0
    assert leases[0] == claimed_lease  # outside the window: no renewal
    assert leases[1] == 1025.0 + 30.0  # inside the window: renewed before page 2
    assert leases[2] == 1025.0 + 30.0  # back outside the window: no renewal
    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED


def test_renewal_keeps_long_running_job_alive(make_env, materials, reference_snapshot):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11")
    # every page takes 25s: without renewal the lease (30s) would lapse
    env.worker("worker-a", hooks=_AdvanceClock(env.clock, 25)).run_until_idle()
    assert env.storage.get_job(job.job_id).status is JobStatus.SUCCEEDED
    assert env.snapshot("DOC-11") == reference_snapshot


def test_lease_expires_mid_page_takeover_and_zombie_completion_rejected(
    make_env, materials, reference_snapshot
):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11")

    # worker A's OCR on P-11-2 is slow; the lease lapses; worker B finishes
    handled = env.worker(
        "worker-a", hooks=_TakeoverDuringPage(env, "P-11-2")
    ).run_once()
    assert handled is True  # A notices the lost lease and stops quietly

    job_after = env.storage.get_job(job.job_id)
    assert job_after.status is JobStatus.SUCCEEDED
    assert job_after.worker_id == "worker-b"

    # exactly one artifact per page, one manifest; A's attempt was fenced
    assert [a.page_id for a in env.storage.list_page_artifacts("DOC-11")] == [
        "P-11-1", "P-11-2", "P-11-3",
    ]
    attempts = [a for a in env.storage.list_page_attempts("DOC-11") if a.page_id == "P-11-2"]
    assert [(a.worker_id, a.status) for a in attempts] == [
        ("worker-a", AttemptStatus.REJECTED),
        ("worker-b", AttemptStatus.SUCCEEDED),
    ]
    assert env.snapshot("DOC-11") == reference_snapshot


def test_concurrent_workers_same_version_no_duplicate_pages_or_manifest(
    make_env, materials, reference_snapshot
):
    env = _success_env(make_env, materials)
    job_a = env.submit("DOC-11", "R2")
    job_b = env.submit("DOC-11", "R2")

    barrier = threading.Barrier(2)
    errors: list[BaseException] = []

    def run(worker_id: str) -> None:
        try:
            env.worker(worker_id, hooks=_BarrierPages(barrier)).run_until_idle()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(f"wt-{i}",)) for i in (1, 2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors
    assert env.storage.get_job(job_a.job_id).status is JobStatus.SUCCEEDED
    assert env.storage.get_job(job_b.job_id).status is JobStatus.SUCCEEDED
    # one artifact per page, one manifest — whichever worker wrote first
    assert len(env.storage.list_page_artifacts("DOC-11", version="R2")) == 3
    assert env.snapshot("DOC-11") == reference_snapshot


def test_concurrent_cross_version_workers_publish_one_manifest_per_version(
    make_env, materials
):
    # fault-free references for each version on its own
    ref1_env = _success_env(make_env, materials)
    ref1_env.submit("DOC-11", "R1")
    ref1_env.worker().run_until_idle()
    ref_v1 = ref1_env.snapshot("DOC-11", "artifact.v1")

    ref2_env = _success_env(make_env, materials)
    ref2_env.submit("DOC-11", "R2")
    ref2_env.worker().run_until_idle()
    ref_v2 = ref2_env.snapshot("DOC-11", "artifact.v2")

    env = _success_env(make_env, materials)
    job_r1 = env.submit("DOC-11", "R1")
    job_r2 = env.submit("DOC-11", "R2")

    barrier = threading.Barrier(2)
    errors: list[BaseException] = []

    def run(worker_id: str) -> None:
        try:
            env.worker(worker_id, hooks=BarrierBeforePublish(barrier)).run_until_idle()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(f"wt-{i}",)) for i in (1, 2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors
    assert env.storage.get_job(job_r1.job_id).status is JobStatus.SUCCEEDED
    assert env.storage.get_job(job_r2.job_id).status is JobStatus.SUCCEEDED
    # regardless of how reuse vs rerun interleaved, both manifests are
    # complete and identical to their fault-free single-worker references
    assert env.snapshot("DOC-11", "artifact.v1") == ref_v1
    assert env.snapshot("DOC-11", "artifact.v2") == ref_v2


def test_cancel_race_from_another_thread(make_env, materials):
    env = _success_env(make_env, materials)
    job = env.submit("DOC-11")
    entered = threading.Event()
    release = threading.Event()
    errors: list[BaseException] = []

    def run() -> None:
        try:
            env.worker("worker-a", hooks=_CancelBetweenPages("P-11-2", entered, release)).run_once()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    assert entered.wait(timeout=10)  # worker is inside the page loop
    env.jobs.cancel(job.job_id)  # cancel lands mid-processing
    release.set()
    thread.join(timeout=30)

    assert not errors
    assert env.storage.get_job(job.job_id).status is JobStatus.CANCELLED
    # the cancelled job never publishes; page 1's work may stay, nothing more
    assert env.storage.get_manifest("DOC-11") is None
    assert [a.page_id for a in env.storage.list_page_artifacts("DOC-11")] == ["P-11-1"]
    assert env.worker("worker-b").run_until_idle() == 0  # never re-claimed
