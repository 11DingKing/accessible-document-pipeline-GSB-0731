"""Domain exceptions for the accessible document pipeline.

Pure Python: no FastAPI, no vendor SDKs, no I/O.
"""
from __future__ import annotations


class DomainError(Exception):
    """Base class for all domain-level errors."""


class DocumentNotFound(DomainError):
    pass


class JobNotFound(DomainError):
    pass


class InvalidJobState(DomainError):
    """Raised when an operation is not legal for the job's current status."""


class UnknownRedactionVersion(DomainError):
    pass


class DuplicateDocument(DomainError):
    pass


class ConversionError(DomainError):
    """The converter could not produce usable page content."""


class OcrTimeoutError(DomainError):
    """OCR did not finish within its budget."""


class JobCancelled(DomainError):
    """Signals that a running job was cancelled and processing must stop."""


class LeaseLost(DomainError):
    """The worker no longer holds the lease for the job it was processing."""


class ArtifactConflict(DomainError):
    """An immutable artifact or manifest would be overwritten with new content."""
