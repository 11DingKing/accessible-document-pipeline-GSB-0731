from __future__ import annotations

import threading


class InMemoryStorage:
    def __init__(self) -> None:
        self._artifacts: dict[str, bytes] = {}
        self._manifests: dict[str, bytes] = {}
        self._lock = threading.RLock()

    def store_artifact(self, key: str, data: bytes) -> str:
        with self._lock:
            if key not in self._artifacts:
                self._artifacts[key] = data
            return key

    def artifact_exists(self, key: str) -> bool:
        with self._lock:
            return key in self._artifacts

    def store_manifest(self, key: str, data: bytes) -> str:
        with self._lock:
            if key not in self._manifests:
                self._manifests[key] = data
            return key

    def manifest_exists(self, key: str) -> bool:
        with self._lock:
            return key in self._manifests

    def get_manifest(self, key: str) -> bytes | None:
        with self._lock:
            return self._manifests.get(key)

    @property
    def artifacts(self) -> dict[str, bytes]:
        return dict(self._artifacts)

    @property
    def manifests(self) -> dict[str, bytes]:
        return dict(self._manifests)
