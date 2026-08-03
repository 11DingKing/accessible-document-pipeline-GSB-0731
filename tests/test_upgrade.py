from __future__ import annotations

import json
import threading
import time

import pytest

from tests.conftest import build_fresh, comparable_manifest, run_to_completion


def _submit_r1(container, document_id="DOC-20"):
    container.jobs.submit_job(document_id, redaction_version="R1")
    job_id = container.repo.list_unfinished_jobs()[0]["job_id"]
    worker = container.build_worker("r1-worker")
    assert worker.run_job(job_id) == "COMPLETED"
    return job_id


def _r1_manifest(container, job_id):
    return container.repo.get_manifest(job_id, "R1")


def _r2_manifest(container, job_id):
    return container.repo.get_manifest(job_id, "R2")


def _artifact_text(container, page_id, version):
    art = container.repo.get_artifact(page_id, version)
    blocks = json.loads(art["blocks_json"])
    return " ".join(b["text"] for b in blocks)


def _block_order(container, page_id, version):
    art = container.repo.get_artifact(page_id, version)
    blocks = json.loads(art["blocks_json"])
    return [b["blockId"] for b in blocks]


def test_rerun_set_precision_for_r1_to_r2():
    container = build_fresh()
    job_id = _submit_r1(container, "DOC-20")

    plan = container.upgrade.plan_upgrade(job_id, "R2")

    assert plan.from_version == "R1"
    assert plan.to_version == "R2"
    assert set(plan.rerun_page_ids) == {"P-20-2", "P-20-3"}
    assert set(plan.reused_page_ids) == {"P-20-1"}


def test_r1_redaction_differs_from_r2_for_both_types():
    container = build_fresh()
    job_id = _submit_r1(container, "DOC-20")

    r1_p20_2 = _artifact_text(container, "P-20-2", "R1")
    r1_p20_3 = _artifact_text(container, "P-20-3", "R1")
    r1_p20_1 = _artifact_text(container, "P-20-1", "R1")

    assert "110101199001011234" not in r1_p20_2
    assert "[REDACTED:PRC_ID]" in r1_p20_2
    assert "13800138000" in r1_p20_2, "R1 must NOT redact mobile"
    assert "[REDACTED:MOBILE_PHONE]" not in r1_p20_2

    assert "13900139000" in r1_p20_3, "R1 must NOT redact mobile on P-20-3"
    assert "[REDACTED:MOBILE_PHONE]" not in r1_p20_3

    assert "110101199001011234" not in r1_p20_1
    assert "[REDACTED:PRC_ID]" in r1_p20_1

    container.upgrade.upgrade(job_id, "R2")
    worker = container.build_worker("r2-worker")
    assert worker.run_job(job_id) == "COMPLETED"

    r2_p20_2 = _artifact_text(container, "P-20-2", "R2")
    r2_p20_3 = _artifact_text(container, "P-20-3", "R2")
    r2_p20_1 = _artifact_text(container, "P-20-1", "R2")

    assert "110101199001011234" not in r2_p20_2
    assert "13800138000" not in r2_p20_2
    assert "[REDACTED:PRC_ID]" in r2_p20_2
    assert "[REDACTED:MOBILE_PHONE]" in r2_p20_2

    assert "13900139000" not in r2_p20_3
    assert "[REDACTED:MOBILE_PHONE]" in r2_p20_3

    assert r2_p20_1 == r1_p20_1, (
        "P-20-1 only has PRC_ID, same under R1 and R2; no rerun needed"
    )


def test_reading_order_is_stable_across_versions():
    container = build_fresh()
    job_id = _submit_r1(container, "DOC-20")
    container.upgrade.upgrade(job_id, "R2")
    worker = container.build_worker("r2-worker")
    worker.run_job(job_id)

    for page_id in ("P-20-1", "P-20-2", "P-20-3"):
        r1_order = _block_order(container, page_id, "R1")
        r2_order = _block_order(container, page_id, "R2")
        assert r1_order == r2_order, (
            f"reading order changed for {page_id}: {r1_order} vs {r2_order}"
        )

    r1_m = _r1_manifest(container, job_id)
    r2_m = _r2_manifest(container, job_id)
    r1_page_order = [p["pageId"] for p in sorted(r1_m["pages"], key=lambda p: p["order"])]
    r2_page_order = [p["pageId"] for p in sorted(r2_m["pages"], key=lambda p: p["order"])]
    assert r1_page_order == r2_page_order == ["P-20-1", "P-20-2", "P-20-3"]


def test_r1_manifest_remains_immutable_after_r2_publish():
    container = build_fresh()
    job_id = _submit_r1(container, "DOC-20")

    r1_before = _r1_manifest(container, job_id)
    assert r1_before is not None
    r1_hash_before = r1_before["manifest_hash"]
    r1_pages_before = json.dumps(r1_before["pages"], sort_keys=True)

    container.upgrade.upgrade(job_id, "R2")
    worker = container.build_worker("r2-worker")
    worker.run_job(job_id)

    r1_after = _r1_manifest(container, job_id)
    assert r1_after is not None
    assert r1_after["manifest_hash"] == r1_hash_before
    assert json.dumps(r1_after["pages"], sort_keys=True) == r1_pages_before
    assert r1_after["manifest_version"] == "artifact.v1"

    r2 = _r2_manifest(container, job_id)
    assert r2 is not None
    assert r2["manifest_version"] == "artifact.v2"
    assert r2["redaction_version"] == "R2"
    assert r2["manifest_hash"] != r1_hash_before

    manifests = container.repo.list_manifests(job_id)
    assert len(manifests) == 2
    versions = {m["redaction_version"] for m in manifests}
    assert versions == {"R1", "R2"}


def test_crash_on_last_rerun_page_query_sees_only_complete_r1():
    container = build_fresh()
    job_id = _submit_r1(container, "DOC-20")

    complete_r1 = _r1_manifest(container, job_id)
    assert complete_r1 is not None

    def fail_on_last_rerun_page(key: str) -> None:
        if "P-20-3" in key and "/R2/" in key:
            raise RuntimeError("injected crash on last rerun page")

    container.fault_storage.before_artifact_store = fail_on_last_rerun_page

    container.upgrade.upgrade(job_id, "R2")
    worker_a = container.build_worker("worker-a")
    with pytest.raises(RuntimeError, match="injected crash"):
        worker_a.run_job(job_id)

    assert _r2_manifest(container, job_id) is None, (
        "R2 manifest must not be published when last page crashed"
    )

    r2_p20_2 = container.repo.get_artifact("P-20-2", "R2")
    assert r2_p20_2 is not None, "earlier rerun page P-20-2 should have R2 artifact"
    r2_p20_3 = container.repo.get_artifact("P-20-3", "R2")
    assert r2_p20_3 is None, "last page P-20-3 must not have an R2 artifact"

    current = container.jobs.get_job_detail(job_id)
    visible_manifest = current["manifest"]
    assert visible_manifest is not None
    assert visible_manifest["redaction_version"] == "R1", (
        "query must see the complete R1 manifest, never a mixed R1/R2 state"
    )
    assert visible_manifest["manifest_hash"] == complete_r1["manifest_hash"]

    r1_artifacts = container.repo.list_artifacts(job_id, "R1")
    r2_artifacts = container.repo.list_artifacts(job_id, "R2")
    assert len(r1_artifacts) == 3, "R1 artifacts must remain complete"
    assert len(r2_artifacts) == 2, (
        "P-20-1 (reused) and P-20-2 (rerun) have R2 artifacts; P-20-3 crashed"
    )
    r2_page_ids = {a["page_id"] for a in r2_artifacts}
    assert r2_page_ids == {"P-20-1", "P-20-2"}

    container.fault_storage.before_artifact_store = None
    worker_b = container.build_worker("worker-b")
    result = worker_b.run_job(job_id)
    assert result == "COMPLETED"

    r2 = _r2_manifest(container, job_id)
    assert r2 is not None
    assert r2["manifest_version"] == "artifact.v2"
    assert len(r2["pages"]) == 3

    r2_artifacts_after = container.repo.list_artifacts(job_id, "R2")
    assert len(r2_artifacts_after) == 3

    r1_still = _r1_manifest(container, job_id)
    assert r1_still["manifest_hash"] == complete_r1["manifest_hash"]

    expected_r2 = comparable_manifest(run_to_completion(build_fresh(), "DOC-20"))
    detail = container.jobs.get_job_detail(job_id)
    recovered = comparable_manifest(detail)
    assert [p["pageId"] for p in recovered["pages"]] == [
        p["pageId"] for p in expected_r2["pages"]
    ]
    for actual, expected in zip(recovered["pages"], expected_r2["pages"]):
        assert actual["artifactHash"] == expected["artifactHash"], (
            f"{actual['pageId']} hash mismatch"
        )
        assert actual["missingAltText"] == expected["missingAltText"]
    assert recovered["redactionVersion"] == "R2"


def test_r2_page_attempts_recorded_per_page():
    container = build_fresh()
    job_id = _submit_r1(container, "DOC-20")

    container.upgrade.upgrade(job_id, "R2")
    worker = container.build_worker("r2-worker")
    worker.run_job(job_id)

    for pid in ("P-20-2", "P-20-3"):
        attempts = container.repo.list_attempts(job_id, pid)
        r2_attempts = [a for a in attempts if a["redaction_version"] == "R2"]
        assert len(r2_attempts) >= 1, f"{pid} must have an R2 attempt record"
        latest = r2_attempts[-1]
        assert latest["status"] == "COMPLETED"
        assert latest["input_hash"]
        assert latest["content_hash"]

    p20_1_attempts = container.repo.list_attempts(job_id, "P-20-1")
    r2_p20_1 = [a for a in p20_1_attempts if a["redaction_version"] == "R2"]
    assert len(r2_p20_1) == 0, (
        "P-20-1 was reused from R1 and must not produce a new R2 worker attempt"
    )
