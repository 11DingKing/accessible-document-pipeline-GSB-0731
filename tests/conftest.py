"""Shared fixtures, environment factory and fault-injection doubles.

No network, no system OCR binary: OCR/converter are scripted fakes, the
clock is mutable so tests can expire leases deterministically.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.adapters.clock import MutableClock
from app.adapters.fakes import FakeConverter, FakeOcr
from app.adapters.sqlite_storage import SqliteStorage
from app.domain.ports import NoopWorkerHooks
from app.domain.services import DocumentService, JobService, Worker

MATERIALS_PATH = Path(__file__).resolve().parent.parent / "materials" / "document-jobs.json"


@pytest.fixture()
def materials() -> dict:
    return json.loads(MATERIALS_PATH.read_text(encoding="utf-8"))


def success_scripts(materials: dict) -> dict[str, list[str]]:
    """Scripts where every page's final OCR outcome succeeds (no timeouts)."""
    scripts: dict[str, list[str]] = {}
    for page_id, attempts in materials["fakeOcr"].items():
        texts = [v for _, v in sorted(attempts.items()) if v != "TIMEOUT"]
        scripts[page_id] = [texts[-1]] if texts else [f"OCR文本 {page_id}"]
    return scripts


class Env:
    """A self-contained pipeline: storage + services + scripted adapters."""

    def __init__(
        self,
        materials: dict,
        ocr: FakeOcr | None = None,
        converter=None,
        storage: SqliteStorage | None = None,
        clock: MutableClock | None = None,
    ) -> None:
        self.storage = storage or SqliteStorage(":memory:")
        self.clock = clock or MutableClock()
        self.converter = converter or FakeConverter(texts=materials.get("fakeText", {}))
        self.ocr = ocr or FakeOcr.from_materials(materials["fakeOcr"])
        self.documents = DocumentService(self.storage)
        self.jobs = JobService(self.storage, self.clock)
        for doc in materials["documents"]:
            self.documents.register_document(
                doc["documentId"], [(p["pageId"], p["kind"]) for p in doc["pages"]]
            )

    def worker(
        self,
        worker_id: str = "worker-1",
        hooks=None,
        lease_seconds: float = 30.0,
        renew_before_seconds: float = 10.0,
    ) -> Worker:
        return Worker(
            self.storage, self.converter, self.ocr, self.clock,
            worker_id, lease_seconds, renew_before_seconds, hooks,
        )

    def submit(self, document_id: str, redaction_version: str | None = None):
        return self.jobs.submit(document_id, redaction_version)

    def snapshot(self, document_id: str, version: str | None = None) -> dict:
        """The observable, determinism-relevant output of a run."""
        manifest = self.storage.get_manifest(document_id, version=version)
        assert manifest is not None, f"no {version or 'latest'} manifest for {document_id}"
        artifacts = self.storage.list_page_artifacts(
            document_id, version=manifest.redaction_version
        )
        return {
            "manifestVersion": manifest.manifest_version,
            "pageOrder": [a.page_id for a in artifacts],
            "artifactHashes": [(a.page_id, a.content_hash) for a in artifacts],
            "redactionVersion": manifest.redaction_version,
            "pendingAltText": list(manifest.pending_alt_text),
            "readingOrder": list(manifest.reading_order),
            "outline": [o["text"] for o in manifest.outline],
            "manifestHash": manifest.manifest_hash,
        }


@pytest.fixture()
def make_env(materials):
    def _make(ocr: FakeOcr | None = None, converter=None, storage=None, clock=None) -> Env:
        return Env(materials, ocr=ocr, converter=converter, storage=storage, clock=clock)

    return _make


@pytest.fixture()
def env(materials) -> Env:
    """Default environment: OCR follows the materials script (incl. timeout)."""
    return Env(materials)


@pytest.fixture()
def reference_snapshot(make_env, materials) -> dict:
    """Snapshot of one fault-free DOC-11 execution (no OCR timeouts)."""
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    env.submit("DOC-11")
    assert env.worker().run_until_idle() == 1
    return env.snapshot("DOC-11")


# -- fault-injection doubles -------------------------------------------------


class SimulatedCrash(Exception):
    """Abrupt worker crash: the job is left RUNNING with its lease."""


class CrashBeforePublish(NoopWorkerHooks):
    """Crashes the worker the first time it is about to publish."""

    def __init__(self) -> None:
        self.fired = False

    def before_publish(self, job) -> None:
        if not self.fired:
            self.fired = True
            raise SimulatedCrash("crashed right before manifest publish")


class CrashAfterPages(NoopWorkerHooks):
    """Crashes the worker after N page artifacts have been saved."""

    def __init__(self, n: int) -> None:
        self._n = n
        self._count = 0

    def after_page_saved(self, job, artifact) -> None:
        self._count += 1
        if self._count == self._n:
            raise SimulatedCrash(f"crashed after {self._n} pages")


class CrashOnAttemptStart(NoopWorkerHooks):
    """Crashes the worker right after the attempt for ``page_id`` begins —
    the attempt stays STARTED and no artifact is written (stalled mid-OCR)."""

    def __init__(self, page_id: str) -> None:
        self._page_id = page_id

    def after_attempt_started(self, job, attempt) -> None:
        if attempt.page_id == self._page_id:
            raise SimulatedCrash(f"stalled during page {self._page_id}")


class CancelBeforePublish(NoopWorkerHooks):
    """Cancels the job inside the publish window (cancel/publish race)."""

    def __init__(self, jobs: JobService, job_id: str) -> None:
        self._jobs = jobs
        self._job_id = job_id

    def before_publish(self, job) -> None:
        self._jobs.cancel(self._job_id)


class CancelAfterFirstPage(NoopWorkerHooks):
    """Cancels the job while the worker is between pages."""

    def __init__(self, jobs: JobService, job_id: str) -> None:
        self._jobs = jobs
        self._job_id = job_id
        self._fired = False

    def after_page_saved(self, job, artifact) -> None:
        if not self._fired:
            self._fired = True
            self._jobs.cancel(self._job_id)


class TakeoverAfterFirstPage(NoopWorkerHooks):
    """Simulates a stalled worker: expires the lease and lets a second
    worker claim and finish the job while the first one is still 'running'."""

    def __init__(self, env: Env, takeover_worker_id: str = "worker-b") -> None:
        self._env = env
        self._takeover_id = takeover_worker_id
        self._fired = False

    def after_page_saved(self, job, artifact) -> None:
        if self._fired:
            return
        self._fired = True
        self._env.clock.advance(31)  # let the 30s lease expire
        self._env.worker(self._takeover_id).run_until_idle()


class BarrierBeforePublish(NoopWorkerHooks):
    """Holds two workers at the publish point so they publish concurrently."""

    def __init__(self, barrier) -> None:
        self._barrier = barrier

    def before_publish(self, job) -> None:
        self._barrier.wait(timeout=15)
