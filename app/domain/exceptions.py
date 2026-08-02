"""Domain exceptions. Pure Python."""


class DomainError(Exception):
    """Base class for all domain errors."""


class DocumentNotFound(DomainError):
    pass


class JobNotFound(DomainError):
    pass


class InvalidJobState(DomainError):
    """Operation not allowed in the job's current state (e.g. cancel after success)."""


class UnknownRedactionVersion(DomainError):
    pass


class DuplicateDocument(DomainError):
    pass


class ConversionError(DomainError):
    """The converter failed to extract a page."""


class OcrTimeoutError(DomainError):
    """The OCR engine timed out on a page."""


class JobCancelled(DomainError):
    """Raised inside the worker when a job is cancelled mid-processing."""


class LeaseLost(DomainError):
    """Raised inside the worker when another worker took over the lease."""


class ArtifactConflict(DomainError):
    """A page artifact or manifest already exists with different content.

    This should never happen in a deterministic pipeline; it is raised to
    protect the immutability invariants.
    """
