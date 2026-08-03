from __future__ import annotations

from typing import Any, Protocol

from .entities import PageContent


class ConverterPort(Protocol):
    def convert_page(self, document_id: str, page_id: str, kind: str) -> PageContent:
        ...


class OcrPort(Protocol):
    def extract_text(self, image_reference: str, *, attempt: int) -> str:
        ...


class StoragePort(Protocol):
    def store_artifact(self, key: str, data: bytes) -> str:
        ...

    def artifact_exists(self, key: str) -> bool:
        ...

    def store_manifest(self, key: str, data: bytes) -> str:
        ...

    def manifest_exists(self, key: str) -> bool:
        ...

    def get_manifest(self, key: str) -> bytes | None:
        ...


class ClockPort(Protocol):
    def now_iso(self) -> str:
        ...

    def monotonic(self) -> float:
        ...


class IdGeneratorPort(Protocol):
    def new(self) -> str:
        ...


class JobRepository(Protocol):
    def create_job(self, job: dict[str, Any]) -> None:
        ...

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        ...

    def get_job_by_document(self, document_id: str) -> dict[str, Any] | None:
        ...

    def update_job_status(
        self, job_id: str, status: str, updated_at: str, *, cancel_requested: bool | None = None
    ) -> None:
        ...

    def request_cancel(self, job_id: str, updated_at: str) -> bool:
        ...

    def list_pages(self, job_id: str) -> list[dict[str, Any]]:
        ...

    def create_pages(self, job_id: str, pages: list[dict[str, Any]]) -> None:
        ...

    def update_page(
        self,
        job_id: str,
        page_id: str,
        fields: dict[str, Any],
        *,
        expect_owner: str | None = None,
        expect_attempt_id: str | None = None,
    ) -> bool:
        ...

    def get_page(self, job_id: str, page_id: str) -> dict[str, Any] | None:
        ...

    def claim_next_page(
        self, job_id: str, worker_id: str, now_iso: str, lease_expires_iso: str
    ) -> dict[str, Any] | None:
        ...

    def begin_upgrade(
        self, job_id: str, target_version: str, rerun_page_ids: list[str], now_iso: str
    ) -> None:
        ...

    def record_attempt_input(
        self,
        job_id: str,
        page_id: str,
        attempt_id: str,
        input_hash: str,
        redaction_version: str | None = None,
    ) -> None:
        ...

    def complete_attempt(
        self,
        job_id: str,
        page_id: str,
        attempt_id: str,
        *,
        status: str,
        content_hash: str | None,
        error: str | None,
        finished_at: str,
        redaction_version: str | None = None,
    ) -> None:
        ...

    def list_attempts(self, job_id: str, page_id: str) -> list[dict[str, Any]]:
        ...

    def renew_page_lease(
        self, job_id: str, page_id: str, worker_id: str, lease_expires_iso: str
    ) -> bool:
        ...

    def release_page_lease(self, job_id: str, page_id: str, worker_id: str) -> None:
        ...

    def count_pages_by_status(self, job_id: str) -> dict[str, int]:
        ...

    def save_artifact(self, artifact: dict[str, Any]) -> None:
        ...

    def complete_page(
        self,
        job_id: str,
        page_id: str,
        artifact: dict[str, Any],
        *,
        owner: str,
        attempt_id: str,
        completed_at: str,
    ) -> bool:
        ...

    def get_artifact(self, page_id: str, redaction_version: str) -> dict[str, Any] | None:
        ...

    def list_artifacts(
        self, job_id: str, redaction_version: str | None = None
    ) -> list[dict[str, Any]]:
        ...

    def publish_manifest(self, manifest: dict[str, Any]) -> bool:
        ...

    def get_manifest(
        self, job_id: str, redaction_version: str | None = None
    ) -> dict[str, Any] | None:
        ...

    def list_manifests(self, job_id: str) -> list[dict[str, Any]]:
        ...

    def list_unfinished_jobs(self) -> list[dict[str, Any]]:
        ...

    def requeue_failed_pages(self, job_id: str, now_iso: str) -> int:
        ...
