"""Redaction rules for sensitive fields, versioned.

R1 redacts PRC national IDs; R2 (which succeeds R1) also redacts mobile
phone numbers. The version applied is recorded in every manifest so output
stays auditable and reproducible. Pure Python, fully deterministic.
"""

from __future__ import annotations

import re

from .exceptions import UnknownRedactionVersion

_PATTERNS: dict[str, re.Pattern[str]] = {
    # 18-char PRC resident identity number (17 digits + digit/X checksum)
    "PRC_ID": re.compile(r"(?<!\d)\d{17}[\dXx](?![\dXx])"),
    # 11-digit mainland mobile number
    "MOBILE_PHONE": re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"),
}

REDACTION_RULES: dict[str, tuple[str, ...]] = {
    "R1": ("PRC_ID",),
    "R2": ("PRC_ID", "MOBILE_PHONE"),
}

# Dependency graph: each version succeeds (builds on) at most one earlier
# version, forming a chain. Used to compute precise rerun sets on upgrades.
RULE_SUCCEEDS: dict[str, str | None] = {
    "R1": None,
    "R2": "R1",
}

# R2 succeeds R1, so it is the default for new jobs.
ACTIVE_REDACTION_VERSION = "R2"

MASK_TEMPLATE = "[REDACTED:{type}]"


def rule_ancestors(version: str) -> list[str]:
    """Earlier versions on the succeeds chain, nearest first."""
    if version not in REDACTION_RULES:
        raise UnknownRedactionVersion(f"unknown redaction rules version: {version!r}")
    ancestors: list[str] = []
    current = RULE_SUCCEEDS.get(version)
    while current is not None:
        ancestors.append(current)
        current = RULE_SUCCEEDS.get(current)
    return ancestors


def rule_delta(from_version: str, to_version: str) -> tuple[frozenset[str], frozenset[str]]:
    """(added, removed) sensitive types when moving from one version to another."""
    for version in (from_version, to_version):
        if version not in REDACTION_RULES:
            raise UnknownRedactionVersion(f"unknown redaction rules version: {version!r}")
    from_types = frozenset(REDACTION_RULES[from_version])
    to_types = frozenset(REDACTION_RULES[to_version])
    return to_types - from_types, from_types - to_types


def scan_sensitive_types(text: str) -> tuple[str, ...]:
    """All known sensitive types present in the text (registry-wide scan).

    Recorded per page artifact so rerun-set planning can decide exactly
    which pages a rule upgrade affects, without re-running OCR.
    """
    return tuple(sorted(t for t, pattern in _PATTERNS.items() if pattern.search(text)))


def resolve_redaction_version(requested: str | None) -> str:
    version = requested if requested is not None else ACTIVE_REDACTION_VERSION
    if version not in REDACTION_RULES:
        raise UnknownRedactionVersion(f"unknown redaction rules version: {version!r}")
    return version


def redact_text(text: str, version: str) -> str:
    """Mask every sensitive field covered by the given rules version."""
    if version not in REDACTION_RULES:
        raise UnknownRedactionVersion(f"unknown redaction rules version: {version!r}")
    for sensitive_type in REDACTION_RULES[version]:
        text = _PATTERNS[sensitive_type].sub(MASK_TEMPLATE.format(type=sensitive_type), text)
    return text
