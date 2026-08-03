from __future__ import annotations

import re
from dataclasses import dataclass


PRC_ID_PATTERN = re.compile(r"(?<!\d)([1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx])(?!\d)")
MOBILE_PHONE_PATTERN = re.compile(r"(?<!\d)(1[3-9]\d{9})(?!\d)")

REDACTION_PLACEHOLDERS = {
    "PRC_ID": "[REDACTED:PRC_ID]",
    "MOBILE_PHONE": "[REDACTED:MOBILE_PHONE]",
}

SENSITIVE_PATTERNS = {
    "PRC_ID": PRC_ID_PATTERN,
    "MOBILE_PHONE": MOBILE_PHONE_PATTERN,
}


@dataclass(frozen=True)
class RedactionRule:
    version: str
    types: tuple[str, ...]
    succeeds: str | None = None

    def redact(self, text: str) -> str:
        result = text
        for t in self.types:
            pattern = SENSITIVE_PATTERNS.get(t)
            if pattern is not None:
                result = pattern.sub(REDACTION_PLACEHOLDERS[t], result)
        return result


def matched_sensitive_types(text: str) -> frozenset[str]:
    found: set[str] = set()
    for name, pattern in SENSITIVE_PATTERNS.items():
        if pattern.search(text):
            found.add(name)
    return frozenset(found)


class RedactionService:
    def __init__(self, rules: list[RedactionRule]) -> None:
        self._rules_by_version: dict[str, RedactionRule] = {r.version: r for r in rules}
        self._chain = self._resolve_chain(rules)
        self._latest = self._chain[-1]
        self._manifest_versions = {
            rule.version: f"artifact.v{idx + 1}"
            for idx, rule in enumerate(self._chain)
        }

    @staticmethod
    def _resolve_chain(rules: list[RedactionRule]) -> list[RedactionRule]:
        by_successor = {r.succeeds: r for r in rules if r.succeeds is not None}
        first = next((r for r in rules if r.succeeds is None), rules[0])
        chain: list[RedactionRule] = []
        current: RedactionRule | None = first
        seen: set[str] = set()
        while current is not None and current.version not in seen:
            seen.add(current.version)
            chain.append(current)
            current = by_successor.get(current.version)
        return chain

    @property
    def latest_version(self) -> str:
        return self._latest.version

    @property
    def chain(self) -> list[RedactionRule]:
        return list(self._chain)

    def get_rule(self, version: str) -> RedactionRule:
        return self._rules_by_version[version]

    def manifest_version_for(self, redaction_version: str) -> str:
        return self._manifest_versions[redaction_version]

    def redact(self, text: str, version: str) -> str:
        return self.get_rule(version).redact(text)

    def added_types(self, old_version: str, new_version: str) -> frozenset[str]:
        old = set(self.get_rule(old_version).types)
        new = set(self.get_rule(new_version).types)
        return frozenset(new - old)

    def is_successor(self, old_version: str, new_version: str) -> bool:
        try:
            old_idx = [r.version for r in self._chain].index(old_version)
            new_idx = [r.version for r in self._chain].index(new_version)
        except ValueError:
            return False
        return new_idx > old_idx

    def rerun_page_ids(
        self,
        old_version: str,
        new_version: str,
        page_records: list[dict],
    ) -> list[str]:
        if not self.is_successor(old_version, new_version):
            raise ValueError(
                f"{new_version} is not a successor of {old_version}"
            )
        added = self.added_types(old_version, new_version)
        rerun: list[str] = []
        old_types = set(self.get_rule(old_version).types)
        for rec in page_records:
            matched = frozenset(rec.get("matched_types") or [])
            stored_input_hash = rec.get("input_hash")
            current_input_hash = rec.get("current_input_hash")
            if stored_input_hash is not None and current_input_hash is not None:
                if stored_input_hash != current_input_hash:
                    rerun.append(rec["page_id"])
                    continue
            if matched & added:
                rerun.append(rec["page_id"])
                continue
            if not (matched <= old_types) and matched:
                rerun.append(rec["page_id"])
        return rerun
