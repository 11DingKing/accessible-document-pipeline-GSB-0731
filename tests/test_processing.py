"""Domain behavior: redaction, structure, immutability, purity rules."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from app.adapters.fakes import FakeOcr
from app.domain.exceptions import DuplicateDocument
from app.domain.models import JobStatus

from conftest import success_scripts


def test_redaction_masks_sensitive_fields(env, materials):
    job = env.submit("DOC-11")
    env.worker().run_until_idle()  # OCR attempt1 on P-11-2 times out -> FAILED
    env.jobs.retry(job.job_id)
    env.worker().run_until_idle()  # attempt2 succeeds

    id_page = env.storage.get_page_artifact("DOC-11", "P-11-2")
    assert id_page.blocks[0].text == "身份证号 [REDACTED:PRC_ID]"
    assert "110101199001011234" not in id_page.blocks[0].text

    phone_page = env.storage.get_page_artifact("DOC-11", "P-11-3")
    assert phone_page.blocks[0].text == "电话 [REDACTED:MOBILE_PHONE]"
    assert "13800138000" not in phone_page.blocks[0].text


def test_redaction_version_r1_keeps_phone_numbers(make_env, materials):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    env.documents.register_document("DOC-R1", [("P-11-3", "SCAN")])
    env.submit("DOC-R1", redaction_version="R1")
    env.worker().run_until_idle()

    page = env.storage.get_page_artifact("DOC-R1", "P-11-3")
    assert page.blocks[0].text == "电话 13800138000"  # R1 covers PRC_ID only
    manifest = env.storage.get_manifest("DOC-R1")
    assert manifest.redaction_version == "R1"


def test_manifest_is_immutable_and_adopted_by_later_jobs(make_env, materials):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    first = env.submit("DOC-11")
    env.worker().run_until_idle()
    manifest = env.storage.get_manifest("DOC-11")

    second = env.submit("DOC-11")
    assert env.worker().run_until_idle() == 1

    after = env.storage.get_manifest("DOC-11")
    assert after.manifest_id == manifest.manifest_id  # still the original
    assert after.manifest_hash == manifest.manifest_hash
    assert after.published_at == manifest.published_at
    assert env.storage.get_job(second.job_id).status is JobStatus.SUCCEEDED
    assert env.storage.get_job(first.job_id).status is JobStatus.SUCCEEDED


def test_artifacts_are_not_duplicated_on_repeated_runs(make_env, materials):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    env.submit("DOC-11")
    env.worker().run_until_idle()
    hashes_before = [(a.page_id, a.content_hash) for a in env.storage.list_page_artifacts("DOC-11")]

    env.submit("DOC-11")
    env.worker().run_until_idle()
    artifacts_after = env.storage.list_page_artifacts("DOC-11")
    assert [(a.page_id, a.content_hash) for a in artifacts_after] == hashes_before


def test_reading_order_and_pending_alt_text(make_env, materials):
    env = make_env(ocr=FakeOcr(success_scripts(materials)))
    env.submit("DOC-11")
    env.worker().run_until_idle()
    snap = env.snapshot("DOC-11")
    assert snap["pageOrder"] == ["P-11-1", "P-11-2", "P-11-3"]
    assert snap["pendingAltText"] == ["P-11-2", "P-11-3"]  # both SCAN pages
    assert snap["readingOrder"] == ["P-11-1#b0", "P-11-2#b0", "P-11-3#b0"]


def test_re_registering_same_document_is_idempotent(env):
    doc = env.documents.register_document("DOC-11", [("P-11-1", "TEXT"), ("P-11-2", "SCAN"), ("P-11-3", "SCAN")])
    assert len(doc.pages) == 3
    with pytest.raises(DuplicateDocument):
        env.documents.register_document("DOC-11", [("P-11-1", "TEXT")])


def test_domain_layer_has_no_framework_or_vendor_imports():
    forbidden = {"fastapi", "starlette", "pydantic", "uvicorn", "sqlite3", "httpx", "requests"}
    domain_dir = Path(__file__).resolve().parent.parent / "app" / "domain"
    for path in domain_dir.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = {alias.name.split(".")[0] for alias in node.names}
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = {node.module.split(".")[0]}
            else:
                continue
            assert not (names & forbidden), f"{path.name} imports {names & forbidden}"
