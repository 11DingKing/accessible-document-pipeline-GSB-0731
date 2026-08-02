from enum import Enum


class JobStatus(str, Enum):
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class PageStatus(str, Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class PageKind(str, Enum):
    TEXT = "TEXT"
    SCAN = "SCAN"


class BlockRole(str, Enum):
    HEADING = "heading"
    PARAGRAPH = "paragraph"
