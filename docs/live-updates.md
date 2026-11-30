# Live screen subscriptions (FastAPI)

Connect to `/api/v1/adwiser/live` through the dashboard's same-origin proxy.
The HTTP-only `adw_session` cookie authenticates the upgrade. The browser Origin
must exactly match one of `WS_ALLOWED_ORIGINS`; this applies behind a proxy too.
No trust in arbitrary `X-Forwarded-Host` is needed. Keep the API bound to loopback
when the dashboard proxy runs on the same host.

## Protocol (JSON text frames)

| Direction | Example |
|---|---|
| Server → client | `{"type":"ready","intervalMs":5000}` |
| Client → server | `{"type":"subscribe","path":"/overview?site=site-hq&range=live"}` |
| Server → client | `{"type":"update","path":"/overview?range=live&site=site-hq","payload":{"meta":{},"data":{}},"intervalMs":1000}` |
| Client → server | `{"type":"unsubscribe"}` |
| Server → client | `{"type":"error","path":"/overview","status":503,"error":{"code":"API_UNAVAILABLE","message":"Live update failed."}}` |

Subscription paths are relative to `/api/v1/adwiser`. The server sorts query keys
and uses URLSearchParams-compatible form encoding. Allowed screens: `/overview`,
`/aps`, `/aps/{apId}`, `/clients`, `/clients/{staId}`, `/flows`, `/flows/{flowId}`,
`/scheduler`, `/alerts`. Query keys: `site`, `range`, `from`, `to`; `version` is
accepted only for `/scheduler`. Duplicate query keys are rejected. The REST
handler validates values. Events, alert detail, admin and session remain HTTP.

A connection follows one screen at a time. A new subscription replaces the old
one. The server removes its channel and cancels its computation when the last
subscriber leaves. Successful responses use the existing REST envelope except
that `meta.user` and `meta.permissions` are removed. The browser retains its
identity/permissions from `/session`. `intervalMs` on an update is an optional
extension indicating the channel's actual configured target interval.

Channels are keyed by canonical path and sorted permission set. The current
Monitor routes use role permissions and a shared site inventory; if per-user
site scopes or personalized data are introduced later, the channel key and
sharing policy must be extended before those routes are exposed to live sharing.
A channel runs one read-only REST request per cycle using HTTPX ASGITransport
with a subscriber's own cookie. REST authentication and authorization run as
normal. The representative's returned permission set and identity must match
before sharing. Each peer is independently revalidated before delivery; idle
connections are also checked about every minute. Revocation or a permission
change closes the connection with 4401, requiring the browser to refresh its
session through sign-in rather than keep stale UI grants. This deliberately
improves on the reference implementation's permission-channel reassignment.

## Configuration

| Setting | Default | Meaning |
|---|---|---|
| `WS_ALLOWED_ORIGINS` | empty | Exact trusted browser origins, comma-separated; required for WebSocket use |
| `LIVE_PUSH_INTERVAL_MS` | 5000 | Normal/rolling historical target interval, minimum 5000 |
| `LIVE_FAST_INTERVAL_MS` | 1000 | Live target for `resolution.1s`, minimum 1000 |
| `LIVE_MAX_SOCKETS_PER_USER` | 10 | Shared cap across generalized and legacy endpoints |
| `LIVE_MAX_CHANNELS` | 128 | Maximum concurrent distinct generalized channels |
| `ENABLE_BACKGROUND_WORKERS` | true | Set false only on development instances sharing production databases |

The `range=live` screen has the existing permission-based 1s/5s aggregation.
Historical ranges are also subscribable for compatibility with the developer's
client, and are pushed at the normal interval; large historical queries may be
expensive. Existing REST historical refresh metadata remains unchanged. Slow
computations can exceed the target interval. Pending delivery queues hold one
latest message per socket; slow sends time out. Messages over 4096 bytes and
excessive subscription commands are rejected. The supplied start script uses
one Uvicorn worker, a 4096-byte incoming WebSocket frame limit, and ping/pong.
Use a single process for this in-memory channel manager; multiple processes
would duplicate channel computations and per-process connection limits.

The previous `/api/v1/adwiser/ws/overview` remains available for compatibility,
with its prior `snapshot` protocol and cache. Its sockets share the connection
cap, so previous single-account load tests above ten sockets no longer apply.

## Local verification

`python -m unittest discover -s tests -p test_live_protocol.py -v` runs isolated
protocol tests with a fake database and representative REST endpoints. It does
not require access to live telemetry. To deploy, install requirements, configure
the trusted dashboard origin, start the backend using the existing service
procedure, and restart the dashboard after rebuilding it. Use HTTPS/WSS in
production and the existing secure-cookie configuration. No schema migration is
needed for this feature.
