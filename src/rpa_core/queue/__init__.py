"""Cola de trabajo persistente con la semántica de Blue Prism, reutilizable por cualquier proceso."""

from rpa_core.queue.reader import QueueNotFoundError, QueueReader, QueueSnapshot
from rpa_core.queue.work_queue import (
    COMPLETED,
    EXCEPTION,
    PENDING,
    STATUSES,
    WORKING,
    DuplicateRequestError,
    ItemRecord,
    NewItem,
    RequestRecord,
    StaleItemError,
    WorkQueue,
)

__all__ = [
    "COMPLETED",
    "EXCEPTION",
    "PENDING",
    "STATUSES",
    "WORKING",
    "DuplicateRequestError",
    "ItemRecord",
    "NewItem",
    "QueueNotFoundError",
    "QueueReader",
    "QueueSnapshot",
    "RequestRecord",
    "StaleItemError",
    "WorkQueue",
]
