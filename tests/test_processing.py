from tests.conftest import artifact_hashes, comparable_manifest, run_to_completion


def test_happy_path_doc11_produces_expected_manifest(container):
    detail = run_to_completion(container, "DOC-11")
    job = detail["job"]
    assert job["status"] == "COMPLETED"
    assert job["redaction_version"] == "R2"

    manifest = comparable_manifest(detail)
    assert manifest["documentId"] == "DOC-11"
    assert manifest["redactionVersion"] == "R2"
    assert manifest["documentTitle"] == "民事起诉状"

    pages = manifest["pages"]
    assert [p["pageId"] for p in pages] == ["P-11-1", "P-11-2", "P-11-3"]
    assert [p["order"] for p in pages] == [0, 1, 2]

    assert pages[0]["title"] == "民事起诉状"
    assert pages[0]["missingAltText"] == []

    assert pages[1]["title"] is None
    assert pages[1]["missingAltText"] == ["img-P-11-2"]

    assert pages[2]["title"] is None
    assert pages[2]["missingAltText"] == ["img-P-11-3"]


def test_happy_path_redacts_sensitive_fields(container):
    run_to_completion(container, "DOC-11")
    p11_2 = container.repo.get_artifact("P-11-2", "R2")
    p11_3 = container.repo.get_artifact("P-11-3", "R2")
    import json

    blocks_2 = json.loads(p11_2["blocks_json"])
    blocks_3 = json.loads(p11_3["blocks_json"])
    text_2 = " ".join(b["text"] for b in blocks_2)
    text_3 = " ".join(b["text"] for b in blocks_3)
    assert "110101199001011234" not in text_2
    assert "[REDACTED:PRC_ID]" in text_2
    assert "13800138000" not in text_3
    assert "[REDACTED:MOBILE_PHONE]" in text_3


def test_happy_path_doc12_heading_title(container):
    detail = run_to_completion(container, "DOC-12")
    manifest = comparable_manifest(detail)
    assert manifest["documentTitle"] == "法律援助决定书"
    assert manifest["pages"][0]["title"] == "法律援助决定书"
    assert manifest["pages"][0]["missingAltText"] == ["img-P-12-1"]


def test_artifact_hashes_are_deterministic(container):
    d1 = run_to_completion(container, "DOC-11")
    h1 = artifact_hashes(d1)

    container2 = container.__class__(container.db) if False else None
    from app.api.container import build_container

    c2 = build_container(db_path=":memory:")
    d2 = run_to_completion(c2, "DOC-11", worker_id="other")
    h2 = artifact_hashes(d2)
    assert h1 == h2
    assert comparable_manifest(d1) == comparable_manifest(d2)


def test_storage_has_immutable_manifest_bytes(container):
    detail = run_to_completion(container, "DOC-11")
    key = detail["manifest"]["storage_key"]
    data1 = container.storage.get_manifest(key)
    assert data1 is not None
    data2 = container.storage.get_manifest(key)
    assert data1 == data2
    assert container.fault_storage.manifest_publish_attempts >= 1


def test_published_manifest_is_immutable(container):
    detail = run_to_completion(container, "DOC-11")
    original = dict(detail["manifest"])
    job_id = detail["job"]["job_id"]

    from app.domain.services import ProcessingContext

    pctx = ProcessingContext(
        job_id=job_id,
        document_id="DOC-11",
        redaction_version="R2",
        worker_id="w-again",
    )
    published = container.publisher.try_publish(pctx)
    assert published is False

    detail2 = container.jobs.get_job_detail(job_id)
    assert detail2["manifest"]["manifest_hash"] == original["manifest_hash"]
    assert detail2["manifest"]["storage_key"] == original["storage_key"]
