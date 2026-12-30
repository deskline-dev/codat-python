# Codat API reference

All Codat calls go through Deskline unified dispatch:

```
POST /v1/platform/dispatch
{ "serviceId": "codat", "category": "accounting",
  "resource": "<resource>", "operation": "<operation>",
  "consumerId": "<end user id>", "record": { }, "id": "<record id>",
  "limit": 25, "cursor": "<cursor>", "scopes": ["<resource>:read"] }
```

List responses carry `data` plus a `pagination` block with
`nextCursor` and `hasMore`. Errors use the shared Deskline
envelope: `code`, `message`, `fix`, `guideUrl`, and `details`
with a `requestId`.

## Resources

### companies

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_companies(limit=, cursor=), list_all_companies(), iterate_companies()` |
| get | `get_companies(record_id)` |
| create | `create_companies(record)` |
| update | `update_companies(record_id, record)` |
| void | `void_companies(record_id)` |
| delete | `delete_companies(record_id)` |
| batch | `batch_companies(records, item_operation=)` |

### connections

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_connections(limit=, cursor=), list_all_connections(), iterate_connections()` |
| get | `get_connections(record_id)` |
| create | `create_connections(record)` |
| update | `update_connections(record_id, record)` |
| void | `void_connections(record_id)` |
| delete | `delete_connections(record_id)` |
| batch | `batch_connections(records, item_operation=)` |

### integrations

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_integrations(limit=, cursor=), list_all_integrations(), iterate_integrations()` |
| get | `get_integrations(record_id)` |
| create | `create_integrations(record)` |
| update | `update_integrations(record_id, record)` |
| void | `void_integrations(record_id)` |
| delete | `delete_integrations(record_id)` |
| batch | `batch_integrations(records, item_operation=)` |

### webhooks

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_webhooks(limit=, cursor=), list_all_webhooks(), iterate_webhooks()` |
| get | `get_webhooks(record_id)` |
| create | `create_webhooks(record)` |
| update | `update_webhooks(record_id, record)` |
| void | `void_webhooks(record_id)` |
| delete | `delete_webhooks(record_id)` |
| batch | `batch_webhooks(records, item_operation=)` |

## Platform endpoints this client also uses

| Endpoint | Purpose |
| --- | --- |
| POST /v1/platform/dispatch | Every resource operation above |
| GET /v1/platform/coverage | Live coverage list for all connectors |
| GET /v1/end-users, POST /v1/end-users | End users for hosted connect |
| POST /v1/auth-sessions | Hosted connect sessions |
| GET /v1/webhook-endpoints, POST /v1/webhook-endpoints | Webhook endpoints |
| GET /health | Service health |
