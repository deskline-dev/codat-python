"""Async Deskline Codat client.

Zero runtime dependencies: the client uses ``urllib.request`` from
the standard library, and the async client runs the same transport in an executor unless you pass your own async transport.

A transport is any callable with this shape::

    transport(method, url, headers, body_bytes, timeout_seconds)
        -> (status, response_headers, response_body_bytes)

Response header names may use any case. A transport raises an
exception for network-level failures; HTTP error statuses are
returned, not raised.
"""

from __future__ import annotations

import json
import os
import random
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from .errors import APIConnectionError, APIConnectionTimeoutError, DesklineError

__version__ = "0.1.0"

SERVICE_ID = "codat"
CATEGORY = "accounting"

RESOURCES = [
    {
        "resource": "companies",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "connections",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "integrations",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "webhooks",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    }
]

_RETRYABLE_STATUSES = (429, 502, 503, 504)
_DEFAULT_BASE_URL = "https://deskline.dev"

Transport = Callable[
    [str, str, Dict[str, str], Optional[bytes], float],
    Tuple[int, Mapping[str, str], bytes],
]


def _urllib_transport(method, url, headers, body, timeout):
    request = urllib.request.Request(url, data=body, method=method)
    for key, value in headers.items():
        request.add_header(key, value)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers.items()) if err.headers else {}, err.read()


def _header(headers: Mapping[str, str], name: str) -> Optional[str]:
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def _parse(status, headers, raw):
    parsed: Any = {}
    if raw:
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            parsed = {}
    if 200 <= status < 300:
        return parsed
    raise DesklineError(status, parsed, _header(headers, "x-request-id"))


class _Base:
    def __init__(self, api_key=None, base_url=None, timeout_seconds=60.0,
                 max_retries=2, retry_base_seconds=0.25, transport=None,
                 sleep=time.sleep):
        self.api_key = api_key if api_key is not None else os.environ.get("DESKLINE_API_KEY")
        if not self.api_key:
            raise ValueError(
                "A Deskline API key is required: pass api_key or set DESKLINE_API_KEY.")
        self.base_url = (base_url or os.environ.get("DESKLINE_BASE_URL")
                         or _DEFAULT_BASE_URL).rstrip("/")
        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = int(max_retries)
        self.retry_base_seconds = float(retry_base_seconds)
        self.transport = transport or _urllib_transport
        self.sleep = sleep

    def _headers(self, extra=None):
        headers = {
            "authorization": "Bearer " + self.api_key,
            "content-type": "application/json",
            "accept": "application/json",
            "user-agent": "deskline-codat-python/" + __version__,
        }
        if extra:
            headers.update(extra)
        return headers

    def _backoff(self, attempt, headers):
        retry_after = _header(headers, "retry-after") if headers else None
        if retry_after:
            try:
                return min(max(float(retry_after), 0.0), 30.0)
            except ValueError:
                try:
                    when = parsedate_to_datetime(retry_after)
                    return min(max(when.timestamp() - time.time(), 0.0), 30.0)
                except (TypeError, ValueError):
                    pass
        return self.retry_base_seconds * (2 ** attempt) + random.random() * self.retry_base_seconds

    def _dispatch_body(self, resource, operation, consumer_id=None,
                       company_id=None, record=None, record_id=None,
                       limit=None, cursor=None, scopes=None, extra=None):
        body: Dict[str, Any] = {
            "serviceId": SERVICE_ID,
            "category": CATEGORY,
            "resource": resource,
            "operation": operation,
            "scopes": scopes or [
                resource + ":read", resource + ":write", resource + ":delete"],
        }
        if consumer_id:
            body["consumerId"] = consumer_id
        if company_id:
            body["companyId"] = company_id
        if record is not None:
            body["record"] = record
        if record_id is not None:
            body["id"] = record_id
        if limit is not None:
            body["limit"] = limit
        if cursor is not None:
            body["cursor"] = cursor
        if extra:
            body.update(extra)
        return body

    def _dispatch_headers(self, consumer_id=None):
        headers = {"x-deskline-service-id": SERVICE_ID}
        if consumer_id:
            headers["x-deskline-consumer-id"] = consumer_id
        return headers

import asyncio


class AsyncDesklineCodatClient(_Base):
    """Async Deskline client for Codat."""

    def __init__(self, *args, async_transport=None, async_sleep=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.async_transport = async_transport
        self.async_sleep = async_sleep or asyncio.sleep

    async def request(self, method, path, body=None, extra_headers=None,
                      idempotency_key=None):
        """Generic request helper for any documented operation."""
        headers = self._headers(extra_headers)
        safe = method.upper() == "GET"
        if method.upper() != "GET":
            if isinstance(idempotency_key, str) and idempotency_key:
                headers["idempotency-key"] = idempotency_key
                safe = True
            elif idempotency_key is not False:
                headers["idempotency-key"] = str(uuid.uuid4())
                safe = True
        payload = None if body is None else json.dumps(body).encode("utf-8")
        last_error: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                if self.async_transport is not None:
                    status, resp_headers, raw = await self.async_transport(
                        method.upper(), self.base_url + path, headers, payload,
                        self.timeout_seconds)
                else:
                    loop = asyncio.get_running_loop()
                    status, resp_headers, raw = await loop.run_in_executor(
                        None,
                        lambda: self.transport(
                            method.upper(), self.base_url + path, headers,
                            payload, self.timeout_seconds),
                    )
            except Exception as err:
                last_error = APIConnectionError("Deskline request did not complete.")
                last_error.__cause__ = err
                if not safe or attempt == self.max_retries:
                    raise last_error
                await self.async_sleep(self._backoff(attempt, None))
                continue
            try:
                return _parse(status, resp_headers, raw)
            except DesklineError as err:
                last_error = err
                if not safe or status not in _RETRYABLE_STATUSES or attempt == self.max_retries:
                    raise
                await self.async_sleep(self._backoff(attempt, resp_headers))
        raise last_error if last_error else RuntimeError("Request failed.")

    async def health(self):
        return await self.request("GET", "/health")

    async def dispatch(self, resource, operation, consumer_id=None, **fields):
        """One unified dispatch call for Codat."""
        body = self._dispatch_body(resource, operation, consumer_id=consumer_id,
                                   **fields)
        return await self.request(
            "POST", "/v1/platform/dispatch", body,
            extra_headers=self._dispatch_headers(consumer_id))

    def for_consumer(self, consumer_id):
        return AsyncBoundCodatConsumer(self, consumer_id)

    async def create_end_user(self, input_data):
        return await self.request("POST", "/v1/end-users", dict(input_data))

    async def create_auth_session(self, input_data):
        return await self.request("POST", "/v1/auth-sessions", dict(input_data))

    async def list_companies(self, consumer_id=None, limit=None, cursor=None):
        """List one page of companies records."""
        return await self.dispatch("companies", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_companies(self, consumer_id=None, limit=None):
        """Fetch every companies record, following cursors."""
        out = []
        async for item in self.iterate_companies(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_companies(self, consumer_id=None, limit=None):
        """Yield every companies record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_companies(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_companies(self, record_id, consumer_id=None):
        """Get one companies record by ID."""
        return await self.dispatch("companies", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_companies(self, record, consumer_id=None):
        """Create a companies record."""
        return await self.dispatch("companies", "create", consumer_id=consumer_id, record=record)

    async def update_companies(self, record_id, record, consumer_id=None):
        """Update a companies record by ID."""
        return await self.dispatch("companies", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_companies(self, record_id, consumer_id=None):
        """Void a companies record by ID."""
        return await self.dispatch("companies", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_companies(self, record_id, consumer_id=None):
        """Delete a companies record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("companies", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_companies(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many companies records in a single dispatch."""
        return await self.dispatch("companies", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_connections(self, consumer_id=None, limit=None, cursor=None):
        """List one page of connections records."""
        return await self.dispatch("connections", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_connections(self, consumer_id=None, limit=None):
        """Fetch every connections record, following cursors."""
        out = []
        async for item in self.iterate_connections(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_connections(self, consumer_id=None, limit=None):
        """Yield every connections record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_connections(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_connections(self, record_id, consumer_id=None):
        """Get one connections record by ID."""
        return await self.dispatch("connections", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_connections(self, record, consumer_id=None):
        """Create a connections record."""
        return await self.dispatch("connections", "create", consumer_id=consumer_id, record=record)

    async def update_connections(self, record_id, record, consumer_id=None):
        """Update a connections record by ID."""
        return await self.dispatch("connections", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_connections(self, record_id, consumer_id=None):
        """Void a connections record by ID."""
        return await self.dispatch("connections", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_connections(self, record_id, consumer_id=None):
        """Delete a connections record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("connections", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_connections(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many connections records in a single dispatch."""
        return await self.dispatch("connections", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_integrations(self, consumer_id=None, limit=None, cursor=None):
        """List one page of integrations records."""
        return await self.dispatch("integrations", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_integrations(self, consumer_id=None, limit=None):
        """Fetch every integrations record, following cursors."""
        out = []
        async for item in self.iterate_integrations(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_integrations(self, consumer_id=None, limit=None):
        """Yield every integrations record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_integrations(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_integrations(self, record_id, consumer_id=None):
        """Get one integrations record by ID."""
        return await self.dispatch("integrations", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_integrations(self, record, consumer_id=None):
        """Create an integrations record."""
        return await self.dispatch("integrations", "create", consumer_id=consumer_id, record=record)

    async def update_integrations(self, record_id, record, consumer_id=None):
        """Update an integrations record by ID."""
        return await self.dispatch("integrations", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_integrations(self, record_id, consumer_id=None):
        """Void an integrations record by ID."""
        return await self.dispatch("integrations", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_integrations(self, record_id, consumer_id=None):
        """Delete an integrations record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("integrations", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_integrations(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many integrations records in a single dispatch."""
        return await self.dispatch("integrations", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_webhooks(self, consumer_id=None, limit=None, cursor=None):
        """List one page of webhooks records."""
        return await self.dispatch("webhooks", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_webhooks(self, consumer_id=None, limit=None):
        """Fetch every webhooks record, following cursors."""
        out = []
        async for item in self.iterate_webhooks(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_webhooks(self, consumer_id=None, limit=None):
        """Yield every webhooks record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_webhooks(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_webhooks(self, record_id, consumer_id=None):
        """Get one webhooks record by ID."""
        return await self.dispatch("webhooks", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_webhooks(self, record, consumer_id=None):
        """Create a webhooks record."""
        return await self.dispatch("webhooks", "create", consumer_id=consumer_id, record=record)

    async def update_webhooks(self, record_id, record, consumer_id=None):
        """Update a webhooks record by ID."""
        return await self.dispatch("webhooks", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_webhooks(self, record_id, consumer_id=None):
        """Void a webhooks record by ID."""
        return await self.dispatch("webhooks", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_webhooks(self, record_id, consumer_id=None):
        """Delete a webhooks record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("webhooks", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_webhooks(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many webhooks records in a single dispatch."""
        return await self.dispatch("webhooks", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})


class AsyncBoundCodatConsumer:
    """An async Codat client bound to one end user (consumer)."""

    def __init__(self, client, consumer_id):
        self._client = client
        self._consumer_id = consumer_id

    async def dispatch(self, resource, operation, **fields):
        return await self._client.dispatch(
            resource, operation, consumer_id=self._consumer_id, **fields)

    async def list_companies(self, limit=None, cursor=None):
        """List one page of companies records."""
        return await self.dispatch("companies", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_companies(self, limit=None):
        """Fetch every companies record, following cursors."""
        out = []
        async for item in self.iterate_companies(limit=limit):
            out.append(item)
        return out

    async def iterate_companies(self, limit=None):
        """Yield every companies record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_companies(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_companies(self, record_id):
        """Get one companies record by ID."""
        return await self.dispatch("companies", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_companies(self, record):
        """Create a companies record."""
        return await self.dispatch("companies", "create", consumer_id=self._consumer_id, record=record)

    async def update_companies(self, record_id, record):
        """Update a companies record by ID."""
        return await self.dispatch("companies", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_companies(self, record_id):
        """Void a companies record by ID."""
        return await self.dispatch("companies", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_companies(self, record_id):
        """Delete a companies record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("companies", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_companies(self, records, item_operation="create"):
        """Run one operation over many companies records in a single dispatch."""
        return await self.dispatch("companies", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_connections(self, limit=None, cursor=None):
        """List one page of connections records."""
        return await self.dispatch("connections", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_connections(self, limit=None):
        """Fetch every connections record, following cursors."""
        out = []
        async for item in self.iterate_connections(limit=limit):
            out.append(item)
        return out

    async def iterate_connections(self, limit=None):
        """Yield every connections record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_connections(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_connections(self, record_id):
        """Get one connections record by ID."""
        return await self.dispatch("connections", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_connections(self, record):
        """Create a connections record."""
        return await self.dispatch("connections", "create", consumer_id=self._consumer_id, record=record)

    async def update_connections(self, record_id, record):
        """Update a connections record by ID."""
        return await self.dispatch("connections", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_connections(self, record_id):
        """Void a connections record by ID."""
        return await self.dispatch("connections", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_connections(self, record_id):
        """Delete a connections record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("connections", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_connections(self, records, item_operation="create"):
        """Run one operation over many connections records in a single dispatch."""
        return await self.dispatch("connections", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_integrations(self, limit=None, cursor=None):
        """List one page of integrations records."""
        return await self.dispatch("integrations", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_integrations(self, limit=None):
        """Fetch every integrations record, following cursors."""
        out = []
        async for item in self.iterate_integrations(limit=limit):
            out.append(item)
        return out

    async def iterate_integrations(self, limit=None):
        """Yield every integrations record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_integrations(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_integrations(self, record_id):
        """Get one integrations record by ID."""
        return await self.dispatch("integrations", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_integrations(self, record):
        """Create an integrations record."""
        return await self.dispatch("integrations", "create", consumer_id=self._consumer_id, record=record)

    async def update_integrations(self, record_id, record):
        """Update an integrations record by ID."""
        return await self.dispatch("integrations", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_integrations(self, record_id):
        """Void an integrations record by ID."""
        return await self.dispatch("integrations", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_integrations(self, record_id):
        """Delete an integrations record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("integrations", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_integrations(self, records, item_operation="create"):
        """Run one operation over many integrations records in a single dispatch."""
        return await self.dispatch("integrations", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_webhooks(self, limit=None, cursor=None):
        """List one page of webhooks records."""
        return await self.dispatch("webhooks", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_webhooks(self, limit=None):
        """Fetch every webhooks record, following cursors."""
        out = []
        async for item in self.iterate_webhooks(limit=limit):
            out.append(item)
        return out

    async def iterate_webhooks(self, limit=None):
        """Yield every webhooks record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_webhooks(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_webhooks(self, record_id):
        """Get one webhooks record by ID."""
        return await self.dispatch("webhooks", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_webhooks(self, record):
        """Create a webhooks record."""
        return await self.dispatch("webhooks", "create", consumer_id=self._consumer_id, record=record)

    async def update_webhooks(self, record_id, record):
        """Update a webhooks record by ID."""
        return await self.dispatch("webhooks", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_webhooks(self, record_id):
        """Void a webhooks record by ID."""
        return await self.dispatch("webhooks", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_webhooks(self, record_id):
        """Delete a webhooks record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("webhooks", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_webhooks(self, records, item_operation="create"):
        """Run one operation over many webhooks records in a single dispatch."""
        return await self.dispatch("webhooks", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

