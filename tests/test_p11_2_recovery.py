"""Acceptance test for the P-11-2 recovery narrative.

Encodes the full requested story end to end against the materials:

  1. A single-worker, fault-free run is the equivalence oracle.
  2. Worker A converts the first page, records a fenced attempt (attemptId,
     input hash, owning worker), then stalls mid-P-11-2 (models a timeout).
  3. A's lease expires; worker B takes over the SAME document and reuses the
     round-1 job/document/page IDs, artifact keys, and immutable-manifest
     semantics -- the already-succeeded page is never regenerated.
  4. B hits the scripted P-11-2 OCR timeout and the job fails.
  5. A wakes up late and tries to write back its stale attempt; the write is
     REJECTED by the lease/input-hash fence (no duplicate page artifact).
  6. Retrying the failed page succeeds, and the published manifest's page
     order, hashes, and pending-alt-text list are identical to the fault-free
     single-worker run.
"""
from __future__ import annotations

import pytest

from app.domain.models import AttemptStatus, JobStatus
from app.domain.structuring import build_page_artifact
from conftest import CrashOnAttemptStart, SimulatedCrash


def _page(env, document_id, page_id):
    document = env.storage.get_document(document_id)
    return next(p for p in document.pages if p.page_id == page_id)


def _stale_artifact(env, document_id, page_id, version="R2"):
    """The artifact a zombie worker A might try to write back after its lease is gone."""
    return build_page_artifact(document_id, _page(env, document_id, page_id), "STALE", version)


def test_p11_2_timeout_lease_takeover_and_late_writeback_rejected(env, materials, reference_snapshot):
    lease = materials["lease"]["durationSeconds"]
    job = env.submit("DOC-11", "R2")

    # -- Worker A: convert the first page, then stall while starting P-11-2 ----
    with pytest.raises(SimulatedCrash):
        env.worker(worker_id="A", hooks=CrashOnAttemptStart("P-11-2")).run_once()

    saved = env.storage.list_page_artifacts("DOC-11", "R2")
    assert [a.page_id for a in saved] == ["P-11-1"]  # exactly one page committed

    # Every recorded attempt carries attemptId, input hash, and owning worker.
    attempts = env.storage.list_page_attempts("DOC-11", job.job_id)
    for a in attempts:
        assert a.attempt_id.startswith("att-")
        assert a.input_hash
        assert a.worker_id == "A"
    p1 = next(a for a in attempts if a.page_id == "P-11-1")
    assert p1.status == AttemptStatus.SUCCEEDED
    zombie = next(a for a in attempts if a.page_id == "P-11-2")
    assert zombie.status == AttemptStatus.STARTED  # left open by the stall

    # -- Worker B: takes over after the lease lapses; hits the OCR timeout ----
    env.clock.advance(lease + 1)
    env.worker(worker_id="B").run_until_idle()

    failed = env.storage.get_job(job.job_id)
    assert failed.status == JobStatus.FAILED
    assert failed.worker_id == "B"
    assert "OcrTimeout" in (failed.error or "")
    # Same job/document, no manifest yet, first page not regenerated.
    assert env.storage.get_manifest("DOC-11", "artifact.v2") is None
    p1_after = [a for a in env.storage.list_page_artifacts("DOC-11", "R2") if a.page_id == "P-11-1"]
    assert len(p1_after) == 1
    assert p1_after[0].content_hash == saved[0].content_hash

    # -- Worker A wakes up late and tries to commit its stale attempt --------
    outcome = env.storage.complete_page_attempt(
        zombie.attempt_id, zombie.input_hash, _stale_artifact(env, "DOC-11", "P-11-2"), env.clock.now()
    )
    assert outcome.status == "REJECTED"
    assert outcome.reason in {"LEASE_LOST", "STALE_INPUT"}
    # The rejection is auditable and no P-11-2 artifact leaked from the zombie.
    assert env.storage.get_page_artifact("DOC-11", "P-11-2", "R2") is None
    assert len(env.storage.list_page_artifacts("DOC-11", "R2")) == 1

    # -- Retry: the second scripted OCR attempt on P-11-2 succeeds -----------
    env.jobs.retry(job.job_id)
    env.worker(worker_id="B").run_until_idle()
    assert env.storage.get_job(job.job_id).status == JobStatus.SUCCEEDED

    # No page has more than one artifact despite the crash, takeover, and retry.
    final = env.storage.list_page_artifacts("DOC-11", "R2")
    assert sorted(a.page_id for a in final) == ["P-11-1", "P-11-2", "P-11-3"]

    # Page order, hashes, and pending-alt-text match the fault-free single run.
    assert env.snapshot("DOC-11", "artifact.v2") == reference_snapshot
