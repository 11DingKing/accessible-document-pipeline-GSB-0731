"""Shared fixtures and fault-injection test doubles.

Everything here is hermetic: an in-memory SQLite DB, a hand-advanced clock,
and OCR/converter fakes driven by the materials file. No network, no system
OCR binary.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest

from app.adapters.clock import MutableClock
from app.adapters.fakes import FakeConverter, FakeOcr
from app.adapters.sqlite_storage import SqliteStorage
from app.domain.services import DocumentService, JobService, Worker

MATERIALS_PATH = Path(__file__).resolve().parent.parent / "materials" / "document-jobs.json"

# Text-page content used across tests (the materials only script OCR pages).
TEXT_PAGE_CONTENT = {"P-11-1": "HEADING: 判决书\n正文第一段"}


@pytest.fixture
def materials() -> dict:
    return json.loads(MATERIALS_PATH.read_text(encoding="utf-8"))


def success_scripts(materials: dict) -> dict:
    """OCR scripts with every page's first successful (non-timeout) result,
    so a single fault-free run converts the whole document."""
    scripts: dict[str, list] = {}
    for page_id, attempts in materials["fakeOcr"].items():
        results = [v for _, v in sorted(attempts.items()) if v != "TIMEOUT"]
        scripts[page_id] = list(results) or [""]
    return scripts


class Env:
    """A fully wired, in-memory pipeline for one test."""

    def __init__(self, materials: dict, ocr_scripts: dict | None = None):
        self.materials = materials
        self.storage = SqliteStorage(":memory:")
        self.clock = MutableClock()
        self.converter = FakeConverter(texts=TEXT_PAGE_CONTENT)
        if ocr_scripts is None:
            self.ocr = FakeOcr.from_materials(materials["fakeOcr"])
        else:
            self.ocr = FakeOcr(ocr_scripts)
        self.documents = DocumentService(self.storage)
        self.jobs = JobService(self.storage, self.clock)
        for document in materials["documents"]:
            self.documents.register_document(
                document["documentId"],
                [(p["pageId"], p["kind"]) for p in document["pages"]],
            )

    def worker(self, hooks=None, worker_id: str | None = None) -> Worker:
        return Worker(
            self.storage,
            self.converter,
            self.ocr,
            self.clock,
            worker_id=worker_id,
            lease_seconds=self.materials["lease"]["durationSeconds"],
            renew_before_seconds=self.materials["lease"]["renewBeforeSeconds"],
            hooks=hooks,
        )

    def submit(self, document_id: str, redaction_version: str = "R2"):
        return self.jobs.submit(document_id, redaction_version)

    def snapshot(self, document_id: str, manifest_version: str) -> dict:
        """The observable, order-stable outcome of a converted document."""
        manifest = self.storage.get_manifest(document_id, manifest_version)
        artifacts = self.storage.list_page_artifacts(document_id, _rv(manifest_version))
        return {
            "manifest_hash": manifest.manifest_hash if manifest else None,
            "reading_order": list(manifest.reading_order) if manifest else [],
            "outline": list(manifest.outline) if manifest else [],
            "pending_alt_text": list(manifest.pending_alt_text) if manifest else [],
            "page_hashes": [(a.page_id, a.content_hash) for a in artifacts],
        }


def _rv(manifest_version: str) -> str:
    return {"artifact.v1": "R1", "artifact.v2": "R2"}[manifest_version]


@pytest.fixture
def make_env(materials):
    def _make(ocr_scripts=None) -> Env:
        return Env(materials, ocr_scripts)

    return _make


@pytest.fixture
def env(make_env) -> Env:
    return make_env()


@pytest.fixture
def reference_snapshot(make_env, materials) -> dict:
    """A fault-free reference run of DOC-11 at R2, used as the equivalence oracle."""
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R2")
    env.worker(worker_id="ref").run_until_idle()
    assert env.storage.get_job(job.job_id).status.value == "SUCCEEDED"
    return env.snapshot("DOC-11", "artifact.v2")


# -- fault-injection doubles ----------------------------------------------
class SimulatedCrash(Exception):
    """Raised by a hook to model a worker process dying mid-flight."""


class CrashBeforePublish:
    def __init__(self):
        self.fired = False

    def before_page(self, job_id, page_id):
        pass

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        pass

    def before_publish(self, job_id):
        self.fired = True
        raise SimulatedCrash("crash before publishing manifest")


class CrashAfterPages:
    def __init__(self, n: int):
        self._n = n
        self._count = 0

    def before_page(self, job_id, page_id):
        pass

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        self._count += 1
        if self._count >= self._n:
            raise SimulatedCrash(f"crash after {self._count} pages")

    def before_publish(self, job_id):
        pass


class CrashOnAttemptStart:
    def __init__(self, page_id: str):
        self._page_id = page_id

    def before_page(self, job_id, page_id):
        pass

    def after_attempt_started(self, job_id, page_id):
        if page_id == self._page_id:
            raise SimulatedCrash(f"crash after starting attempt on {page_id}")

    def after_page_saved(self, job_id, page_id):
        pass

    def before_publish(self, job_id):
        pass


class CancelBeforePublish:
    def __init__(self, jobs, job_id: str):
        self._jobs = jobs
        self._job_id = job_id

    def before_page(self, job_id, page_id):
        pass

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        pass

    def before_publish(self, job_id):
        self._jobs.cancel(self._job_id)


class CancelAfterFirstPage:
    def __init__(self, jobs, job_id: str):
        self._jobs = jobs
        self._job_id = job_id
        self._fired = False

    def before_page(self, job_id, page_id):
        pass

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        if not self._fired:
            self._fired = True
            self._jobs.cancel(self._job_id)

    def before_publish(self, job_id):
        pass


class TakeoverAfterFirstPage:
    """After the first page saves, expire the lease and let a second worker
    take over to finish the job."""

    def __init__(self, env: "Env", takeover_id: str):
        self._env = env
        self._takeover_id = takeover_id
        self._fired = False

    def before_page(self, job_id, page_id):
        pass

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        if not self._fired:
            self._fired = True
            self._env.clock.advance(self._env.materials["lease"]["durationSeconds"] + 1)
            self._env.worker(worker_id=self._takeover_id).run_until_idle()

    def before_publish(self, job_id):
        pass


class BarrierBeforePublish:
    """Hold all workers at the publish gate so they race into publish together."""

    def __init__(self, barrier: threading.Barrier):
        self._barrier = barrier

    def before_page(self, job_id, page_id):
        pass

    def after_attempt_started(self, job_id, page_id):
        pass

    def after_page_saved(self, job_id, page_id):
        pass

    def before_publish(self, job_id):
        try:
            self._barrier.wait(timeout=5)
        except threading.BrokenBarrierError:
            pass
