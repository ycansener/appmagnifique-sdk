"""AppMagnifique's dependency-free HTTPS ingestion SDK."""

from .client import (
    APIError,
    BatchRejectedError,
    Client,
    ClientStatus,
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
    "ClientStatus",
    "QueuedAcknowledgement",
    "QueueError",
    "Receipt",
    "Rejection",
    "TransportError",
]
