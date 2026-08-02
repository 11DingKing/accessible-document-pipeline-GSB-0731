"""Data-minimization rules: detect and mask sensitive fields.

Pure Python: no FastAPI, no vendor SDKs, no I/O.
"""
from __future__ import annotations

import re

from .exceptions import UnknownRedactionVersion

# Sensitive-field detectors, keyed by a stable type name.
#   PRC_ID       -- 18-digit resident identity card number (last char may be X).
#   MOBILE_PHONE -- 11-digit mainland China mobile number.
_PATTERNS: dict[str, re.Pattern[str]] = {
    "PRC_ID": re.compile(r"(?<!\d)\d{17}[\dXx](?![\dXx])"),
    "MOBILE_PHONE": re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"),
}

# Redaction rule versions: which sensitive types each version masks.
REDACTION_RULES: dict[str, tuple[str, ...]] = {
    "R1": ("PRC_ID",),
    "R2": ("PRC_ID", "MOBILE_PHONE"),
}

# Version-succession chain: R2 supersedes R1.
RULE_SUCCEEDS: dict[str, str | None] = {
    "R1": None,
    "R2": "R1",
}

ACTIVE_REDACTION_VERSION = "R2"
MASK_TEMPLATE = "[REDACTED:{type}]"


def rule_ancestors(version: str) -> list[str]:
    """Earlier versions on the succeeds chain, nearest first."""
    if version not in REDACTION_RULES:
        raise UnknownRedactionVersion(f"unknown redaction rules version: {version}")
    out: list[str] = []
    parent = RULE_SUCCEEDS.get(version)
    while parent is not None:
        out.append(parent)
        parent = RULE_SUCCEEDS.get(parent)
    return out


def rule_delta(base: str, target: str) -> tuple[frozenset[str], frozenset[str]]:
    """(added, removed) sensitive types when moving from one version to another."""
    for version in (base, target):
        if version not in REDACTION_RULES:
            raise UnknownRedactionVersion(f"unknown redaction rules version: {version}")
    base_types = frozenset(REDACTION_RULES[base])
    target_types = frozenset(REDACTION_RULES[target])
    return target_types - base_types, base_types - target_types


def scan_sensitive_types(text: str) -> tuple[str, ...]:
    return tuple(sorted(name for name, pattern in _PATTERNS.items() if pattern.search(text)))


def resolve_redaction_version(version: str | None) -> str:
    if version is None:
        return ACTIVE_REDACTION_VERSION
    if version not in REDACTION_RULES:
        raise UnknownRedactionVersion(f"unknown redaction rules version: {version}")
    return version


def redact_text(text: str, version: str) -> str:
    """Mask every sensitive field covered by the given rules version."""
    if version not in REDACTION_RULES:
        raise UnknownRedactionVersion(f"unknown redaction rules version: {version}")
    masked = text
    for type_name in REDACTION_RULES[version]:
        masked = _PATTERNS[type_name].sub(MASK_TEMPLATE.format(type=type_name), masked)
    return masked
