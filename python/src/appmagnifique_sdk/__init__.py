"""AppMagnifique's dependency-free HTTPS ingestion SDK."""

from .client import (
    APIError,
    BatchRejectedError,
    Client,
    QueuedAcknowledgement,
    QueueError,
    Receipt,
    Rejection,
    TransportError,
)

__all__ = [
    "APIError",
    "BatchRejectedError",
    "Client",
    "QueuedAcknowledgement",
    "QueueError",
    "Receipt",
    "Rejection",
    "TransportError",
]
