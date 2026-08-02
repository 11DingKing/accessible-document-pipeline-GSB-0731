"""Redaction-version upgrade: rerun only affected pages, keep old immutable."""
from __future__ import annotations

import pytest

from app.adapters.sqlite_storage import SqliteStorage
from app.domain.models import AttemptStatus, JobStatus
from app.domain.services import RerunPlanner
from conftest import Env, SimulatedCrash, success_scripts

V1 = "artifact.v1"
V2 = "artifact.v2"


def _fault_free_upgrade(env):
    """Run R1 to completion, then R2, both fault-free."""
    r1 = env.submit("DOC-11", "R1")
    env.worker(worker_id="r1").run_until_idle()
    assert env.storage.get_job(r1.job_id).status == JobStatus.SUCCEEDED
    snap_v1 = env.snapshot("DOC-11", V1)

    r2 = env.submit("DOC-11", "R2")
    env.worker(worker_id="r2").run_until_idle()
    assert env.storage.get_job(r2.job_id).status == JobStatus.SUCCEEDED
    return snap_v1, env.snapshot("DOC-11", V2)


def test_r1_baseline_masks_only_prc_id_and_records_matches(make_env, materials):
    env = make_env(success_scripts(materials))
    job = env.submit("DOC-11", "R1")
    env.worker(worker_id="r1").run_until_idle()
    id_page = env.storage.get_page_artifact("DOC-11", "P-11-2", "R1")
    phone_page = env.storage.get_page_artifact("DOC-11", "P-11-3", "R1")
    assert id_page.matched_types == ("PRC_ID",)
    assert "[REDACTED:PRC_ID]" in " ".join(b.text for b in id_page.blocks)
    # Phone stays visible under R1, but its presence is recorded.
    assert phone_page.matched_types == ("MOBILE_PHONE",)
    assert "13800138000" in " ".join(b.text for b in phone_page.blocks)


def test_rerun_plan_is_precise(make_env, materials):
    env = make_env(success_scripts(materials))
    env.submit("DOC-11", "R1")
    env.worker(worker_id="r1").run_until_idle()

    plan = {p.page_id: p.action for p in env.jobs.rerun_plan("DOC-11", "R2")}
    # P-11-2 has only a PRC_ID (masked in both) -> REUSE.
    # P-11-3 has a phone number newly masked by R2 -> RERUN.
    # P-11-1 has no sensitive data -> REUSE.
    assert plan["P-11-1"] == RerunPlanner.REUSE
    assert plan["P-11-2"] == RerunPlanner.REUSE
    assert plan["P-11-3"] == RerunPlanner.RERUN


def test_upgrade_reruns_only_affected_pages_and_keeps_v1_immutable(make_env, materials):
    env = make_env(success_scripts(materials))
    snap_v1, snap_v2 = _fault_free_upgrade(env)

    # V1 manifest is untouched by the V2 run.
    assert env.snapshot("DOC-11", V1) == snap_v1

    # P-11-3 (phone) differs between versions; P-11-2 (id) is byte-identical.
    id_v1 = env.storage.get_page_artifact("DOC-11", "P-11-2", "R1")
    id_v2 = env.storage.get_page_artifact("DOC-11", "P-11-2", "R2")
    assert id_v1.content_hash == id_v2.content_hash

    phone_v1 = env.storage.get_page_artifact("DOC-11", "P-11-3", "R1")
    phone_v2 = env.storage.get_page_artifact("DOC-11", "P-11-3", "R2")
    assert phone_v1.content_hash != phone_v2.content_hash
    assert "[REDACTED:MOBILE_PHONE]" in " ".join(b.text for b in phone_v2.blocks)

    # Only P-11-3 required a real reprocess attempt during the R2 job.
    r2_attempts = [
        a for a in env.storage.list_page_attempts("DOC-11")
        if a.job_run_epoch >= 1 and a.status == AttemptStatus.SUCCEEDED
    ]
    r2_pages = {a.page_id for a in env.storage.list_page_attempts("DOC-11") if a.worker_id == "r2"}
    assert r2_pages == {"P-11-3"}


def test_crash_on_last_manifest_page_then_restart_publishes_complete_v2(make_env, materials):
    env = make_env(success_scripts(materials))
    _fault_free_upgrade(env)  # establishes R1 + a first R2 manifest

    # A brand-new document to exercise a crash during manifest page writes.
    env.documents.register_document("DOC-99", [("Q1", "TEXT"), ("Q2", "TEXT")])
    env.converter._texts.update({"Q1": "HEADING: A", "Q2": "HEADING: B"})
    env.ocr = env.ocr  # text pages don't need OCR

    class CrashOnLastManifestPage(SqliteStorage):
        pass

    # Instead of subclassing storage, monkeypatch the seam on the live instance.
    original = env.storage._write_manifest_page
    state = {"armed": True, "calls": 0}

    def flaky(manifest_id, page_id, page_index, content_hash):
        state["calls"] += 1
        if state["armed"] and state["calls"] == 2:
            state["armed"] = False
            raise SimulatedCrash("crash writing last manifest page")
        return original(manifest_id, page_id, page_index, content_hash)

    env.storage._write_manifest_page = flaky
    job = env.submit("DOC-99", "R2")
    with pytest.raises(SimulatedCrash):
        env.worker(worker_id="c1").run_once()

    # The partial manifest insert was rolled back: nothing published.
    assert env.storage.get_manifest("DOC-99", V2) is None
    assert env.storage.get_job(job.job_id).status == JobStatus.RUNNING

    env.storage._write_manifest_page = original
    env.clock.advance(materials["lease"]["durationSeconds"] + 1)
    env.worker(worker_id="c2").run_until_idle()

    manifest = env.storage.get_manifest("DOC-99", V2)
    assert manifest is not None
    assert len(manifest.page_entries) == 2
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
