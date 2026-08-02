"""R1 -> R2 redaction upgrade: precise rerun sets, versioned manifests.

Fixture DOC-R3 (materials):
- P-R3-1 SCAN: hits PRC_ID *and* MOBILE_PHONE
- P-R3-2 TEXT: hits MOBILE_PHONE only
- P-R3-3 TEXT: clean heading (never affected by the R1->R2 delta)

The R2 manifest (artifact.v2) must be computed with the precise rerun set,
published atomically, and must never displace or mutate the R1 manifest.
"""

from __future__ import annotations

import pytest

from app.adapters.fakes import FakeOcr
from app.adapters.sqlite_storage import SqliteStorage
from app.domain.models import AttemptStatus, JobStatus

from conftest import Env, SimulatedCrash, success_scripts

V1, V2 = "artifact.v1", "artifact.v2"


def _fault_free_upgrade(make_env, materials):
    """Reference: R1 then R2, no faults. Returns (v1_snapshot, v2_snapshot)."""
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    env.submit("DOC-R3", "R1")
    env.worker().run_until_idle()
    v1 = env.snapshot("DOC-R3", V1)
    env.submit("DOC-R3", "R2")
    env.worker().run_until_idle()
    v2 = env.snapshot("DOC-R3", V2)
    return v1, v2


def test_r1_baseline_masks_only_prc_id_and_records_matches(env):
    env.submit("DOC-R3", "R1")
    env.worker().run_until_idle()

    both = env.storage.get_page_artifact("DOC-R3", "P-R3-1", "R1")
    assert both.blocks[0].text == "申请人 身份证号 [REDACTED:PRC_ID] 联系电话 13800138000"
    assert both.matched_types == ("MOBILE_PHONE", "PRC_ID")

    phone_only = env.storage.get_page_artifact("DOC-R3", "P-R3-2", "R1")
    assert phone_only.blocks[0].text == "紧急联系人 电话 13900139000"  # R1 keeps phones
    assert phone_only.matched_types == ("MOBILE_PHONE",)

    clean = env.storage.get_page_artifact("DOC-R3", "P-R3-3", "R1")
    assert clean.matched_types == ()

    manifest = env.storage.get_manifest("DOC-R3", V1)
    assert manifest.redaction_version == "R1"
    assert manifest.manifest_version == V1
    assert [p["pageId"] for p in manifest.page_entries] == ["P-R3-1", "P-R3-2", "P-R3-3"]


def test_rerun_plan_is_precise(env):
    env.submit("DOC-R3", "R1")
    env.worker().run_until_idle()
    job11 = env.submit("DOC-11", "R1")
    env.worker().run_until_idle()  # P-11-2 OCR attempt1 times out
    env.jobs.retry(job11.job_id)
    env.worker().run_until_idle()  # attempt2 completes the R1 baseline

    plan = {p.page_id: p for p in env.jobs.rerun_plan("DOC-R3", "R2")}
    # both pages that contain a phone number must be redone; the clean page is reused
    assert plan["P-R3-1"].action == "RERUN"
    assert plan["P-R3-2"].action == "RERUN"
    assert plan["P-R3-3"].action == "REUSE"
    assert plan["P-R3-3"].from_version == "R1"

    plan11 = {p.page_id: p for p in env.jobs.rerun_plan("DOC-11", "R2")}
    assert plan11["P-11-1"].action == "REUSE"  # no sensitive data at all
    assert plan11["P-11-2"].action == "REUSE"  # only PRC_ID, already covered by R1
    assert plan11["P-11-3"].action == "RERUN"  # phone number needs the R2 delta

    # after the upgrade everything is DONE
    env.submit("DOC-R3", "R2")
    env.worker().run_until_idle()
    assert {p.action for p in env.jobs.rerun_plan("DOC-R3", "R2")} == {"DONE"}


def test_upgrade_reruns_only_affected_pages_and_keeps_v1_immutable(env, make_env, materials):
    ref_v1, ref_v2 = _fault_free_upgrade(make_env, materials)

    env.submit("DOC-R3", "R1")
    env.worker().run_until_idle()
    v1_before = env.storage.get_manifest("DOC-R3", V1)
    r1_clean_hash = env.storage.get_page_artifact("DOC-R3", "P-R3-3", "R1").content_hash

    job2 = env.submit("DOC-R3", "R2")
    env.worker().run_until_idle()
    assert env.storage.get_job(job2.job_id).status is JobStatus.SUCCEEDED

    # attempts ledger: only the two affected pages were re-processed
    attempts = env.storage.list_page_attempts("DOC-R3", job_id=job2.job_id)
    assert [(a.page_id, a.status) for a in attempts] == [
        ("P-R3-1", AttemptStatus.SUCCEEDED),
        ("P-R3-2", AttemptStatus.SUCCEEDED),
    ]
    # the clean page was adopted, not regenerated: identical content hash
    r2_clean = env.storage.get_page_artifact("DOC-R3", "P-R3-3", "R2")
    assert r2_clean.content_hash == r1_clean_hash
    assert r2_clean.redaction_version == "R1"  # provenance: produced by R1

    # the two classes of redaction difference under R2
    both = env.storage.get_page_artifact("DOC-R3", "P-R3-1", "R2")
    assert both.blocks[0].text == "申请人 身份证号 [REDACTED:PRC_ID] 联系电话 [REDACTED:MOBILE_PHONE]"
    phone_only = env.storage.get_page_artifact("DOC-R3", "P-R3-2", "R2")
    assert phone_only.blocks[0].text == "紧急联系人 电话 [REDACTED:MOBILE_PHONE]"

    # new manifestVersion, old manifest untouched
    v2 = env.storage.get_manifest("DOC-R3", V2)
    assert v2.manifest_version == V2
    assert v2.redaction_version == "R2"
    v1_after = env.storage.get_manifest("DOC-R3", V1)
    assert (v1_after.manifest_id, v1_after.manifest_hash, v1_after.published_at) == (
        v1_before.manifest_id, v1_before.manifest_hash, v1_before.published_at,
    )

    # stable reading order across versions, and full equality with a
    # fault-free upgrade (page order, hashes, pending alt texts)
    assert v2.reading_order == v1_after.reading_order
    assert env.snapshot("DOC-R3", V1) == ref_v1
    assert env.snapshot("DOC-R3", V2) == ref_v2


class CrashOnLastManifestPage(SqliteStorage):
    """Fails while writing the last page-index row of a manifest, once armed."""

    def __init__(self, path: str, last_page_index: int) -> None:
        super().__init__(path)
        self._last_page_index = last_page_index
        self.armed = False

    def _write_manifest_page(self, manifest_id: str, entry: dict) -> None:
        if self.armed and entry["pageIndex"] == self._last_page_index:
            raise SimulatedCrash("crashed writing the last manifest page index")
        super()._write_manifest_page(manifest_id, entry)


def test_crash_on_last_manifest_page_then_restart_publishes_complete_v2(
    tmp_path, make_env, materials
):
    ref_v1, ref_v2 = _fault_free_upgrade(make_env, materials)
    db_path = str(tmp_path / "r3.db")

    storage = CrashOnLastManifestPage(db_path, last_page_index=2)
    env = make_env(ocr=FakeOcr(success_scripts(materials)), storage=storage)

    env.submit("DOC-R3", "R1")
    env.worker().run_until_idle()
    v1_hash = env.storage.get_manifest("DOC-R3", V1).manifest_hash

    storage.armed = True
    job2 = env.submit("DOC-R3", "R2")
    with pytest.raises(SimulatedCrash):
        env.worker("worker-a").run_once()

    # between crash and restart: only a complete R1 is visible, no v2 at all
    assert env.storage.get_manifest("DOC-R3", V2) is None
    assert env.storage.get_manifest("DOC-R3").manifest_version == V1  # latest = complete R1
    orphans = env.storage._conn.execute(
        "SELECT COUNT(*) AS n FROM manifest_pages "
        "WHERE manifest_id NOT IN (SELECT manifest_id FROM manifests)"
    ).fetchone()["n"]
    assert orphans == 0  # the rolled-back index rows left no trace
    assert env.storage.get_job(job2.job_id).status is JobStatus.RUNNING
    attempts_before = len(env.storage.list_page_attempts("DOC-R3", job_id=job2.job_id))
    storage.close()

    # restart: fresh storage on the same file, same clock; new worker reclaims
    restarted = Env(materials, storage=SqliteStorage(db_path), clock=env.clock)
    restarted.clock.advance(31)  # let the crashed worker's lease expire
    restarted.worker("worker-c").run_until_idle()

    assert restarted.storage.get_job(job2.job_id).status is JobStatus.SUCCEEDED
    # recovery did not re-process any page: no new attempts were begun
    assert len(restarted.storage.list_page_attempts("DOC-R3", job_id=job2.job_id)) == attempts_before

    # now both manifests are visible, complete, and identical to fault-free
    assert restarted.snapshot("DOC-R3", V1) == ref_v1
    assert restarted.snapshot("DOC-R3", V2) == ref_v2
    assert restarted.storage.get_manifest("DOC-R3", V1).manifest_hash == v1_hash
    assert restarted.storage.get_manifest("DOC-R3").manifest_version == V2  # latest = complete R2
