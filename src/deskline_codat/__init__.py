"""Deskline Codat SDK for Python.

Sync and async clients, zero runtime dependencies, Python 3.9 or
later. See the package README for examples.
"""

from .client import RESOURCES, DesklineCodatClient, BoundCodatConsumer, __version__
from .async_client import AsyncBoundCodatConsumer, AsyncDesklineCodatClient
from .errors import APIConnectionError, APIConnectionTimeoutError, DesklineError
from .webhooks import verify_webhook_signature

__all__ = [
    "RESOURCES",
    "AsyncBoundCodatConsumer",
    "AsyncDesklineCodatClient",
    "BoundCodatConsumer",
    "DesklineCodatClient",
    "APIConnectionError",
    "APIConnectionTimeoutError",
    "DesklineError",
    "__version__",
    "verify_webhook_signature",
]
