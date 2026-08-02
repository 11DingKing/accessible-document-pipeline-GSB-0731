from __future__ import annotations

import re
from dataclasses import dataclass


PRC_ID_PATTERN = re.compile(r"(?<!\d)([1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx])(?!\d)")
MOBILE_PHONE_PATTERN = re.compile(r"(?<!\d)(1[3-9]\d{9})(?!\d)")

REDACTION_PLACEHOLDERS = {
    "PRC_ID": "[REDACTED:PRC_ID]",
    "MOBILE_PHONE": "[REDACTED:MOBILE_PHONE]",
}


@dataclass(frozen=True)
class RedactionRule:
    version: str
    types: tuple[str, ...]
    succeeds: str | None = None

    def redact(self, text: str) -> str:
        result = text
        for t in self.types:
            if t == "PRC_ID":
                result = PRC_ID_PATTERN.sub(REDACTION_PLACEHOLDERS["PRC_ID"], result)
            elif t == "MOBILE_PHONE":
                result = MOBILE_PHONE_PATTERN.sub(REDACTION_PLACEHOLDERS["MOBILE_PHONE"], result)
        return result


class RedactionService:
    def __init__(self, rules: list[RedactionRule]) -> None:
        self._rules_by_version: dict[str, RedactionRule] = {r.version: r for r in rules}
        self._latest = self._resolve_latest(rules)

    @staticmethod
    def _resolve_latest(rules: list[RedactionRule]) -> RedactionRule:
        by_successor = {r.succeeds: r for r in rules if r.succeeds is not None}
        roots = [r for r in rules if r.version not in by_successor]
        current = roots[0] if roots else rules[0]
        while current.version in by_successor:
            current = by_successor[current.version]
        return current

    @property
    def latest_version(self) -> str:
        return self._latest.version

    def get_rule(self, version: str) -> RedactionRule:
        return self._rules_by_version[version]

    def redact(self, text: str, version: str) -> str:
        return self.get_rule(version).redact(text)
