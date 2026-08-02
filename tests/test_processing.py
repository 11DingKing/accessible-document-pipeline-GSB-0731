"""Core processing, structuring, redaction, immutability, and layering rules."""
from __future__ import annotations

import ast
from pathlib import Path

import pytest

from app.adapters.fakes import FakeOcr
from app.domain.exceptions import DuplicateDocument
from app.domain.models import JobStatus
from conftest import success_scripts


def _run_success(env, document_id="DOC-11", version="R2"):
    job = env.submit(document_id, version)
    env.worker(worker_id="w1").run_until_idle()
    return job


def test_redaction_masks_sensitive_fields(make_env, materials):
    env = make_env(success_scripts(materials))
    job = _run_success(env)
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED
    id_page = env.storage.get_page_artifact("DOC-11", "P-11-2", "R2")
    phone_page = env.storage.get_page_artifact("DOC-11", "P-11-3", "R2")
    id_text = " ".join(b.text for b in id_page.blocks)
    phone_text = " ".join(b.text for b in phone_page.blocks)
    assert "110101199001011234" not in id_text
    assert "[REDACTED:PRC_ID]" in id_text
    assert "13800138000" not in phone_text
    assert "[REDACTED:MOBILE_PHONE]" in phone_text


def test_redaction_version_r1_keeps_phone_numbers(make_env, materials):
    env = make_env(success_scripts(materials))
    _run_success(env, version="R1")
    phone_page = env.storage.get_page_artifact("DOC-11", "P-11-3", "R1")
    phone_text = " ".join(b.text for b in phone_page.blocks)
    # R1 only masks PRC_ID, so the phone number survives.
    assert "13800138000" in phone_text
    manifest = env.storage.get_manifest("DOC-11", "artifact.v1")
    assert manifest.redaction_version == "R1"


def test_manifest_is_immutable_and_adopted_by_later_jobs(make_env, materials):
    env = make_env(success_scripts(materials))
    job1 = _run_success(env)
    first = env.storage.get_manifest("DOC-11", "artifact.v2")

    job2 = env.submit("DOC-11", "R2")
    env.worker(worker_id="w2").run_until_idle()
    second = env.storage.get_manifest("DOC-11", "artifact.v2")

    assert env.storage.get_job(job2.job_id).status == JobStatus.SUCCEEDED
    # Same manifest identity and hash: re-running does not republish.
    assert second.manifest_id == first.manifest_id
    assert second.manifest_hash == first.manifest_hash
    assert second.published_at == first.published_at


def test_artifacts_are_not_duplicated_on_repeated_runs(make_env, materials):
    env = make_env(success_scripts(materials))
    _run_success(env)
    first = [(a.page_id, a.content_hash) for a in env.storage.list_page_artifacts("DOC-11", "R2")]
    env.submit("DOC-11", "R2")
    env.worker(worker_id="w2").run_until_idle()
    second = [(a.page_id, a.content_hash) for a in env.storage.list_page_artifacts("DOC-11", "R2")]
    assert first == second
    assert len({pid for pid, _ in second}) == len(second)  # one artifact per page


def test_reading_order_and_pending_alt_text(make_env, materials, reference_snapshot):
    env = make_env(success_scripts(materials))
    _run_success(env)
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot


def test_re_registering_same_document_is_idempotent(env):
    doc = env.documents.register_document("DOC-11", [("P-11-1", "TEXT"), ("P-11-2", "SCAN"), ("P-11-3", "SCAN")])
    assert len(doc.pages) == 3
    with pytest.raises(DuplicateDocument):
        env.documents.register_document("DOC-11", [("P-11-1", "TEXT")])


def test_domain_layer_has_no_framework_or_vendor_imports():
    domain_dir = Path(__file__).resolve().parent.parent / "app" / "domain"
    banned_roots = {"fastapi", "starlette", "pydantic", "sqlite3", "uvicorn", "httpx"}
    for path in domain_dir.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in banned_roots, f"{path.name}: {alias.name}"
            elif isinstance(node, ast.ImportFrom):
                module = (node.module or "").split(".")[0]
                assert module not in banned_roots, f"{path.name}: {node.module}"
