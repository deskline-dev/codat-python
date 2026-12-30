"""Sync Deskline Codat client.

Zero runtime dependencies: the client uses ``urllib.request`` from
the standard library.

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


class DesklineCodatClient(_Base):
    """Deskline client for Codat. Server-side only: the API key
    is a secret, so never ship it in a browser or a mobile app."""

    def _client_call(self, _kind, body, consumer_id=None):
        return self.dispatch_raw(body, consumer_id=consumer_id)

    def request(self, method, path, body=None, extra_headers=None,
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
                status, resp_headers, raw = self.transport(
                    method.upper(), self.base_url + path, headers, payload,
                    self.timeout_seconds)
            except Exception as err:  # network-level failure
                last_error = APIConnectionError("Deskline request did not complete.")
                last_error.__cause__ = err
                if not safe or attempt == self.max_retries:
                    raise last_error
                self.sleep(self._backoff(attempt, None))
                continue
            try:
                return _parse(status, resp_headers, raw)
            except DesklineError as err:
                last_error = err
                if not safe or status not in _RETRYABLE_STATUSES or attempt == self.max_retries:
                    raise
                self.sleep(self._backoff(attempt, resp_headers))
        raise last_error if last_error else RuntimeError("Request failed.")

    def health(self):
        """Service health."""
        return self.request("GET", "/health")

    def dispatch(self, resource, operation, consumer_id=None, **fields):
        """One unified dispatch call for Codat."""
        body = self._dispatch_body(resource, operation, consumer_id=consumer_id,
                                   **fields)
        return self.dispatch_raw(body, consumer_id=consumer_id)

    def dispatch_raw(self, body, consumer_id=None):
        return self.request("POST", "/v1/platform/dispatch", body,
                            extra_headers=self._dispatch_headers(consumer_id))

    def for_consumer(self, consumer_id):
        """Bind the client to one end user so calls stay scoped."""
        return BoundCodatConsumer(self, consumer_id)

    # Hosted connect and webhooks, shared by every Deskline connector.

    def list_end_users(self):
        return self.request("GET", "/v1/end-users")

    def create_end_user(self, input_data):
        return self.request("POST", "/v1/end-users", dict(input_data))

    def get_end_user(self, end_user_id):
        return self.request("GET", "/v1/end-users/" + urllib.parse.quote(str(end_user_id), safe=""))

    def create_auth_session(self, input_data):
        return self.request("POST", "/v1/auth-sessions", dict(input_data))

    def list_webhook_endpoints(self):
        return self.request("GET", "/v1/webhook-endpoints")

    def create_webhook_endpoint(self, input_data):
        return self.request("POST", "/v1/webhook-endpoints", dict(input_data))

    def list_companies(self, consumer_id=None, limit=None, cursor=None):
        """List one page of companies records."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_companies(self, consumer_id=None, limit=None):
        """Fetch every companies record, following cursors."""
        return list(self.iterate_companies(consumer_id=consumer_id, limit=limit))

    def iterate_companies(self, consumer_id=None, limit=None):
        """Yield every companies record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_companies(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_companies(self, record_id, consumer_id=None):
        """Get one companies record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_companies(self, record, consumer_id=None):
        """Create a companies record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_companies(self, record_id, record, consumer_id=None):
        """Update a companies record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_companies(self, record_id, consumer_id=None):
        """Void a companies record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_companies(self, record_id, consumer_id=None):
        """Delete a companies record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_companies(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many companies records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_connections(self, consumer_id=None, limit=None, cursor=None):
        """List one page of connections records."""
        return self._client_call("dispatch", self._dispatch_body(
            "connections", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_connections(self, consumer_id=None, limit=None):
        """Fetch every connections record, following cursors."""
        return list(self.iterate_connections(consumer_id=consumer_id, limit=limit))

    def iterate_connections(self, consumer_id=None, limit=None):
        """Yield every connections record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_connections(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_connections(self, record_id, consumer_id=None):
        """Get one connections record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "connections", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_connections(self, record, consumer_id=None):
        """Create a connections record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "connections", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_connections(self, record_id, record, consumer_id=None):
        """Update a connections record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "connections", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_connections(self, record_id, consumer_id=None):
        """Void a connections record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "connections", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_connections(self, record_id, consumer_id=None):
        """Delete a connections record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "connections", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_connections(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many connections records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "connections", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_integrations(self, consumer_id=None, limit=None, cursor=None):
        """List one page of integrations records."""
        return self._client_call("dispatch", self._dispatch_body(
            "integrations", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_integrations(self, consumer_id=None, limit=None):
        """Fetch every integrations record, following cursors."""
        return list(self.iterate_integrations(consumer_id=consumer_id, limit=limit))

    def iterate_integrations(self, consumer_id=None, limit=None):
        """Yield every integrations record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_integrations(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_integrations(self, record_id, consumer_id=None):
        """Get one integrations record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "integrations", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_integrations(self, record, consumer_id=None):
        """Create an integrations record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "integrations", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_integrations(self, record_id, record, consumer_id=None):
        """Update an integrations record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "integrations", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_integrations(self, record_id, consumer_id=None):
        """Void an integrations record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "integrations", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_integrations(self, record_id, consumer_id=None):
        """Delete an integrations record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "integrations", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_integrations(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many integrations records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "integrations", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_webhooks(self, consumer_id=None, limit=None, cursor=None):
        """List one page of webhooks records."""
        return self._client_call("dispatch", self._dispatch_body(
            "webhooks", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_webhooks(self, consumer_id=None, limit=None):
        """Fetch every webhooks record, following cursors."""
        return list(self.iterate_webhooks(consumer_id=consumer_id, limit=limit))

    def iterate_webhooks(self, consumer_id=None, limit=None):
        """Yield every webhooks record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_webhooks(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_webhooks(self, record_id, consumer_id=None):
        """Get one webhooks record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "webhooks", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_webhooks(self, record, consumer_id=None):
        """Create a webhooks record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "webhooks", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_webhooks(self, record_id, record, consumer_id=None):
        """Update a webhooks record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "webhooks", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_webhooks(self, record_id, consumer_id=None):
        """Void a webhooks record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "webhooks", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_webhooks(self, record_id, consumer_id=None):
        """Delete a webhooks record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "webhooks", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_webhooks(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many webhooks records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "webhooks", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)


class BoundCodatConsumer:
    """A Codat client bound to one end user (consumer)."""

    def __init__(self, client, consumer_id):
        self._client = client
        self._consumer_id = consumer_id

    def _client_call(self, _kind, body, consumer_id=None):
        return self._client.dispatch_raw(body, consumer_id=self._consumer_id)

    def dispatch(self, resource, operation, **fields):
        return self._client.dispatch(resource, operation,
                                     consumer_id=self._consumer_id, **fields)

    def list_companies(self, limit=None, cursor=None):
        """List one page of companies records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_companies(self, limit=None):
        """Fetch every companies record, following cursors."""
        return list(self.iterate_companies(limit=limit))

    def iterate_companies(self, limit=None):
        """Yield every companies record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_companies(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_companies(self, record_id):
        """Get one companies record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_companies(self, record):
        """Create a companies record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_companies(self, record_id, record):
        """Update a companies record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_companies(self, record_id):
        """Void a companies record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_companies(self, record_id):
        """Delete a companies record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_companies(self, records, item_operation="create"):
        """Run one operation over many companies records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_connections(self, limit=None, cursor=None):
        """List one page of connections records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "connections", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_connections(self, limit=None):
        """Fetch every connections record, following cursors."""
        return list(self.iterate_connections(limit=limit))

    def iterate_connections(self, limit=None):
        """Yield every connections record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_connections(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_connections(self, record_id):
        """Get one connections record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "connections", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_connections(self, record):
        """Create a connections record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "connections", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_connections(self, record_id, record):
        """Update a connections record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "connections", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_connections(self, record_id):
        """Void a connections record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "connections", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_connections(self, record_id):
        """Delete a connections record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "connections", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_connections(self, records, item_operation="create"):
        """Run one operation over many connections records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "connections", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_integrations(self, limit=None, cursor=None):
        """List one page of integrations records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "integrations", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_integrations(self, limit=None):
        """Fetch every integrations record, following cursors."""
        return list(self.iterate_integrations(limit=limit))

    def iterate_integrations(self, limit=None):
        """Yield every integrations record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_integrations(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_integrations(self, record_id):
        """Get one integrations record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "integrations", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_integrations(self, record):
        """Create an integrations record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "integrations", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_integrations(self, record_id, record):
        """Update an integrations record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "integrations", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_integrations(self, record_id):
        """Void an integrations record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "integrations", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_integrations(self, record_id):
        """Delete an integrations record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "integrations", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_integrations(self, records, item_operation="create"):
        """Run one operation over many integrations records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "integrations", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_webhooks(self, limit=None, cursor=None):
        """List one page of webhooks records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "webhooks", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_webhooks(self, limit=None):
        """Fetch every webhooks record, following cursors."""
        return list(self.iterate_webhooks(limit=limit))

    def iterate_webhooks(self, limit=None):
        """Yield every webhooks record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_webhooks(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_webhooks(self, record_id):
        """Get one webhooks record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "webhooks", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_webhooks(self, record):
        """Create a webhooks record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "webhooks", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_webhooks(self, record_id, record):
        """Update a webhooks record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "webhooks", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_webhooks(self, record_id):
        """Void a webhooks record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "webhooks", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_webhooks(self, record_id):
        """Delete a webhooks record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "webhooks", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_webhooks(self, records, item_operation="create"):
        """Run one operation over many webhooks records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "webhooks", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

