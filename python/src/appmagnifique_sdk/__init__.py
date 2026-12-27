"""AppMagnifique's dependency-free HTTPS ingestion SDK."""

from .client import APIError, Client, Receipt, TransportError

__all__ = ["APIError", "Client", "Receipt", "TransportError"]
