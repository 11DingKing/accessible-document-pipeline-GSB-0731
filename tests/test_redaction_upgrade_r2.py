"""R2 redaction-upgrade acceptance test with a purpose-built fixture.

Fixture document DOC-RG has three SCAN pages:
  * BOTH  -- text hits PRC_ID *and* MOBILE_PHONE
  * PHONE -- text hits MOBILE_PHONE only
  * ID    -- text hits PRC_ID only

Story:
  1. Round 1 publishes a complete R1 (artifact.v1) manifest + page artifacts.
  2. The rerun set for R2 is computed from each page's content match set and the
     rule dependency graph (R2 succeeds R1, adding MOBILE_PHONE):
        BOTH  -> RERUN (phone newly masked and present)
        PHONE -> RERUN
        ID    -> REUSE (only PRC_ID, already masked identically under R1)
  3. R2 (artifact.v2) publishes atomically under a new manifestVersion; the R1
     manifest and its page artifacts stay byte-for-byte immutable.
  4. A crash on the LAST manifest-page index write rolls the publish back, so a
     query only ever sees a complete R1 or a complete R2 -- never mixed pages.
  5. Redaction differs between versions where expected, and reading order is
     stable across versions.
"""
from __future__ import annotations

import pytest

from app.adapters.clock import MutableClock
from app.adapters.fakes import FakeConverter, FakeOcr
from app.adapters.sqlite_storage import SqliteStorage
from app.domain.models import AttemptStatus, JobStatus
from app.domain.services import DocumentService, JobService, RerunPlanner, Worker
from conftest import SimulatedCrash

DOC = "DOC-RG"
BOTH_PAGE = "RG-1"
PHONE_PAGE = "RG-2"
ID_PAGE = "RG-3"
V1, V2 = "artifact.v1", "artifact.v2"
LEASE = 30

_OCR_SCRIPTS = {
    BOTH_PAGE: ["当事人 身份证号 110101199001011234 电话 13800138000"],
    PHONE_PAGE: ["联系电话 13911112222"],
    ID_PAGE: ["身份证号 110101199001011234"],
}


class RgEnv:
    """A hermetic pipeline pre-loaded with the redaction-upgrade fixture."""

    def __init__(self):
        self.storage = SqliteStorage(":memory:")
        self.clock = MutableClock()
        self.converter = FakeConverter()  # SCAN pages -> OCR by image_ref
        self.ocr = FakeOcr(_OCR_SCRIPTS)
        self.documents = DocumentService(self.storage)
        self.jobs = JobService(self.storage, self.clock)
        self.documents.register_document(
            DOC, [(BOTH_PAGE, "SCAN"), (PHONE_PAGE, "SCAN"), (ID_PAGE, "SCAN")]
        )

    def worker(self, worker_id=None):
        return Worker(
            self.storage, self.converter, self.ocr, self.clock,
            worker_id=worker_id, lease_seconds=LEASE, renew_before_seconds=10,
        )

    def run(self, version, worker_id):
        job = self.jobs.submit(DOC, version)
        self.worker(worker_id=worker_id).run_until_idle()
        return job

    def snapshot(self, version):
        mv = {"R1": V1, "R2": V2}[version]
        manifest = self.storage.get_manifest(DOC, mv)
        artifacts = self.storage.list_page_artifacts(DOC, version)
        return {
            "manifest_hash": manifest.manifest_hash if manifest else None,
            "reading_order": list(manifest.reading_order) if manifest else [],
            "pending_alt_text": list(manifest.pending_alt_text) if manifest else [],
            "page_hashes": [(a.page_id, a.content_hash) for a in artifacts],
        }


@pytest.fixture
def rg():
    return RgEnv()


def _paragraph(env, page_id, version):
    art = env.storage.get_page_artifact(DOC, page_id, version)
    return " ".join(b.text for b in art.blocks)


def test_rerun_set_is_computed_from_matches_and_rule_graph(rg):
    r1 = rg.run("R1", "r1")
    assert rg.storage.get_job(r1.job_id).status == JobStatus.SUCCEEDED

    plan = {p.page_id: p.action for p in rg.jobs.rerun_plan(DOC, "R2")}
    assert plan[BOTH_PAGE] == RerunPlanner.RERUN
    assert plan[PHONE_PAGE] == RerunPlanner.RERUN
    assert plan[ID_PAGE] == RerunPlanner.REUSE


def test_reprocess_attempts_cover_exactly_the_rerun_set(rg):
    rg.run("R1", "r1")
    r2 = rg.run("R2", "r2")
    assert rg.storage.get_job(r2.job_id).status == JobStatus.SUCCEEDED

    # Only the RERUN pages get a fresh R2 attempt; the REUSE page is adopted.
    r2_attempt_pages = {
        a.page_id for a in rg.storage.list_page_attempts(DOC, r2.job_id)
        if a.status == AttemptStatus.SUCCEEDED
    }
    assert r2_attempt_pages == {BOTH_PAGE, PHONE_PAGE}
    # The reused page still has a V2 artifact (adopted, not regenerated).
    assert rg.storage.get_page_artifact(DOC, ID_PAGE, "R2") is not None


def test_v2_published_atomically_and_r1_stays_immutable(rg):
    rg.run("R1", "r1")
    r1_snap = rg.snapshot("R1")
    r1_manifest = rg.storage.get_manifest(DOC, V1)

    rg.run("R2", "r2")

    # R1 manifest + page artifacts are untouched by the R2 run.
    assert rg.snapshot("R1") == r1_snap
    after = rg.storage.get_manifest(DOC, V1)
    assert (after.manifest_id, after.manifest_hash, after.published_at) == (
        r1_manifest.manifest_id, r1_manifest.manifest_hash, r1_manifest.published_at
    )
    # The REUSE page keeps an identical content hash across versions.
    assert (
        rg.storage.get_page_artifact(DOC, ID_PAGE, "R1").content_hash
        == rg.storage.get_page_artifact(DOC, ID_PAGE, "R2").content_hash
    )
    v2 = rg.storage.get_manifest(DOC, V2)
    assert v2 is not None and len(v2.page_entries) == 3


def test_redaction_differences_between_versions(rg):
    rg.run("R1", "r1")
    rg.run("R2", "r2")

    # BOTH: phone visible under R1, masked under R2; ID masked in both.
    both_v1 = _paragraph(rg, BOTH_PAGE, "R1")
    both_v2 = _paragraph(rg, BOTH_PAGE, "R2")
    assert "13800138000" in both_v1 and "[REDACTED:PRC_ID]" in both_v1
    assert "13800138000" not in both_v2 and "[REDACTED:MOBILE_PHONE]" in both_v2

    # PHONE: nothing masked under R1, phone masked under R2.
    assert "13911112222" in _paragraph(rg, PHONE_PAGE, "R1")
    assert "[REDACTED:MOBILE_PHONE]" in _paragraph(rg, PHONE_PAGE, "R2")

    # ID: byte-identical between versions.
    assert _paragraph(rg, ID_PAGE, "R1") == _paragraph(rg, ID_PAGE, "R2")


def test_reading_order_is_stable_across_versions(rg):
    rg.run("R1", "r1")
    rg.run("R2", "r2")
    v1 = rg.storage.get_manifest(DOC, V1)
    v2 = rg.storage.get_manifest(DOC, V2)
    expected = [f"{BOTH_PAGE}#b0", f"{PHONE_PAGE}#b0", f"{ID_PAGE}#b0"]
    assert list(v1.reading_order) == expected
    assert list(v2.reading_order) == expected


def test_crash_on_last_manifest_page_then_restart_publishes_complete_v2(rg):
    rg.run("R1", "r1")

    # Build the fault-free V2 reference in a twin environment.
    twin = RgEnv()
    twin.run("R1", "r1")
    twin.run("R2", "r2")
    reference_v2 = twin.snapshot("R2")

    # Arm a crash on the LAST manifest-page index write (3rd of 3 pages).
    original = rg.storage._write_manifest_page
    state = {"calls": 0, "armed": True}

    def flaky(manifest_id, page_id, page_index, content_hash):
        state["calls"] += 1
        if state["armed"] and state["calls"] == 3:
            state["armed"] = False
            raise SimulatedCrash("crash writing last manifest page index")
        return original(manifest_id, page_id, page_index, content_hash)

    rg.storage._write_manifest_page = flaky
    r2 = rg.jobs.submit(DOC, "R2")
    with pytest.raises(SimulatedCrash):
        rg.worker(worker_id="c1").run_once()

    # The whole publish rolled back: no partial/mixed manifest is observable.
    assert rg.storage.get_manifest(DOC, V2) is None
    assert rg.storage.get_job(r2.job_id).status == JobStatus.RUNNING
    # R1 is still fully intact and queryable.
    assert len(rg.storage.get_manifest(DOC, V1).page_entries) == 3

    # Restart: lease lapses, a fresh worker takes over and publishes complete V2.
    rg.storage._write_manifest_page = original
    rg.clock.advance(LEASE + 1)
    rg.worker(worker_id="c2").run_until_idle()

    assert rg.storage.get_job(r2.job_id).status == JobStatus.SUCCEEDED
    v2 = rg.storage.get_manifest(DOC, V2)
    assert v2 is not None and len(v2.page_entries) == 3
    # Recovered V2 equals a fault-free single run: order, hashes, pending alt text.
    assert rg.snapshot("R2") == reference_v2
    # And R1 remained immutable throughout.
    assert len(rg.storage.get_manifest(DOC, V1).page_entries) == 3
