# ADWISER backend

FastAPI serves the Monitor and Signal dashboards. PostgreSQL stores configuration, users, inventory, alerts, events, and sampled schedules. InfluxDB 3 Core holds raw telemetry from the separate generator and ingestion services.

## Run the configured backend

From this directory on Ubuntu, start the backend and check both database connections.

```bash
./start.sh
curl -fsS http://127.0.0.1:3001/health
```

Open [the local API documentation](http://127.0.0.1:3001/docs) for the HTTP routes and schemas. The launcher starts the PostgreSQL container if needed and runs one Uvicorn process on `127.0.0.1:3001`. It writes logs to `.adwiser-runtime/service.log`. Use `./stop.sh` to stop the API gracefully.

## First installation

1. Set up ADWISER ingestion and InfluxDB first. The backend installer reads the ingestion configuration from `~/adwiser-ingestion/.env`. Set `INGESTION_DIR` if ingestion is installed elsewhere.
2. Run `./install.sh` as a regular user. It checks prerequisites, installs Python dependencies into `.venv`, configures `.env`, prepares PostgreSQL 17 in Docker, and applies pending schema migrations. It prompts for the first superadmin if needed.
3. Configure the dashboard's exact browser origin in `WS_ALLOWED_ORIGINS`. Set `CORS_ORIGINS` for cross-origin HTTP requests. Keep deployment credentials in the local `.env`.

For a manually managed database deployment, use Python 3.12, install `requirements.txt` into a virtual environment, and fill a local `.env` using `.env.example`. Apply migrations 001–007 and 009 in numeric order before running the API. Migration 008 is optional demo data. On a configured system with the simulator's Pilot Site inventory, `./start.sh --demo-floor` applies that floor layout where coordinates are missing.

To run against manually managed databases, start Uvicorn directly from this directory.

```bash
.venv/bin/python -B -m uvicorn app.main:app \
  --host 127.0.0.1 --port 3001 --workers 1 \
  --ws websockets --ws-max-size 4096 \
  --ws-ping-interval 25 --ws-ping-timeout 20
```

Environment variables exported in the shell take precedence over `.env` when running Uvicorn directly. For a distributed deployment, configure database hostnames reachable from the backend and point the dashboard proxy at the backend address. Use a private network for service traffic and HTTPS/WSS at the reverse proxy. Background workers are enabled by default. Set `ENABLE_BACKGROUND_WORKERS=false` for an extra development instance sharing an existing database.

## Source map

```text
adwiser-backend/
├── app/
│   ├── main.py
│   ├── config/
│   ├── database/
│   ├── middleware/
│   ├── repositories/
│   ├── routes/
│   ├── services/
│   ├── utils/
│   └── workers/
├── database/
├── install.sh
├── prerequisites.sh
├── start.sh
├── stop.sh
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

The empty `__init__.py` files mark Python packages. A configured checkout also has a private `.env`, an installed `.venv/`, and script-managed files under `.adwiser-runtime/`. The scripts use a lock to prevent overlapping install, start, and stop operations. Python can regenerate `__pycache__` from source. The start script uses `-B` to skip writing bytecode.

| File | Responsibility |
|---|---|
| `app/main.py` | Creates the FastAPI app, registers routes, starts and stops shared resources and workers, and serves health and readiness checks. |
| `app/config/env.py` | Loads `.env` and validates database settings, worker options, and WebSocket limits. |
| `app/database/postgres.py` | Opens and checks the PostgreSQL connection pool. |
| `app/database/influx.py` | Builds the InfluxDB HTTP client and sends SQL queries and connection checks. |
| `app/middleware/auth.py` | Resolves the signed-in user, checks permissions, and formats authentication errors. |
| `app/repositories/inventory.py` | Reads the latest inventory records from InfluxDB. |
| `app/repositories/registration.py` | Upserts the inventory and SLA metadata into PostgreSQL. |
| `app/services/ap_health.py` | Assesses AP health from heartbeat and radio freshness. |
| `app/services/live_cache.py` | Shares snapshot builds and recent results for the legacy overview WebSocket. Cleans up pending builds on shutdown. |
| `app/services/live_manager.py` | Shares live screen computations by path and permission set and queues the latest update for each subscriber. |
| `app/services/live_registry.py` | Validates and normalizes subscription paths and selects the refresh interval. |
| `app/services/monitor.py` | Resolves Monitor request scope, builds response envelopes, and validates JSON actions. |
| `app/services/session.py` | Creates, looks up, and deletes hashed sessions and builds session responses. |
| `app/utils/create_admin.py` | Provides the installer's interactive first-superadmin command. |
| `app/utils/passwords.py` | Hashes and verifies passwords with Argon2. |
| `app/workers/inventory_sync.py` | Refreshes Postgres inventory from InfluxDB every 60 seconds. |
| `app/workers/alert_evaluator.py` | Evaluates telemetry against enabled alert rules every 10 seconds. |
| `app/workers/schedule_sync.py` | Validates sampled slot timings, per-radio allocations, and inventory references before storing schedules in PostgreSQL. |
| `install.sh` | Sets up dependencies, PostgreSQL, configuration, migrations, and the first administrator. |
| `prerequisites.sh` | Supplies the Ubuntu prerequisite functions that the installer sources. |
| `start.sh` | Starts the managed backend, verifies health, and optionally seeds the Pilot Site demo floor. |
| `stop.sh` | Gracefully stops the backend identified by the launcher's PID file. |
| `requirements.txt` | Lists the Python runtime dependencies. |
| `.env.example` | Lists supported configuration keys with example values. |
| `.gitignore` | Keeps credentials, installed dependencies, and generated files out of Git. |

### Routes in `app/routes/`

| File | Responsibility |
|---|---|
| `auth.py` | Login, current session, logout, and login throttling. |
| `admin.py` | User and role management and audit entries for admin changes. |
| `overview.py` | Site KPIs, charts, and overview telemetry. |
| `aps.py` | AP inventory list, radio summary, and health. |
| `ap_detail.py` | AP details and radio histories. |
| `clients.py` | Client list, link metrics, and SLA status. |
| `client_detail.py` | Client details, association history, and related flows. |
| `flows.py` | Flow ledger, detail, and latency distribution. |
| `alerts.py` | Alert list and detail, acknowledgements, resolutions, and notes. |
| `events.py` | Event history and event notes. |
| `scheduler.py` | Stored schedule versions, queue metrics, and the dashboard slot timeline. |
| `signal.py` | Signal filters, performance snapshots, and the SSE feed. |
| `live.py` | WebSocket authentication and subscription handling for live screens and the legacy overview feed. |
| `__init__.py` | Marks the route package. |

### PostgreSQL migrations in `database/`

| File | Responsibility |
|---|---|
| `001_inventory.sql` | Sites, floors, APs, radios, clients, flows, and SLA classes. |
| `002_authentication.sql` | User accounts, role permissions, and default grants. |
| `003_sessions.sql` | Session storage and lookup indexes. |
| `004_audit_alert_base.sql` | Alert rules, alert state, and event history. |
| `005_notes_schedule.sql` | Alert notes, event notes, and schedule storage. |
| `006_alert_rules.sql` | Default alert rules and uniqueness for active conditions. |
| `007_login_throttle.sql` | Login-failure tracking and lookup indexes. |
| `008_pilot_demo_floor.sql` | Optional synthetic floor and AP coordinates for the Pilot Site. |
| `009_schedule_run_identity.sql` | Keys schedule snapshots by site, generator run, and version and adds slot and payload metadata. |

## API and data conventions

<<<<<<< Updated upstream
Migration 009 extends schedule identity from `(site, version)` to `(site, generator-run, version)` without deleting history. It also stores total slots, used percentage and payload size.

## Accounts, roles and recovery

Passwords use Argon2; sessions are random HttpOnly cookies stored only as SHA-256 hashes and expire after 12 hours. `superadmin` receives all permissions. `operator` and `engineer` permissions are stored in `role_permission` and can be changed through Administration. Every query and write is scoped to a site.

Use an existing superadmin and `POST /api/v1/adwiser/admin/users` for normal account creation. For first installation, generate an Argon2 hash locally with `app.utils.passwords.hash_password`, then insert the user with a unique ID and email through `psql`; never place the plaintext password in SQL history. The same controlled procedure can replace `password_hash`, increment `session_version`, and delete that user's `user_session` rows for recovery.

Permissions include `scheduler.view`, `details.engineering`, `mac.full`, `resolution.1s`, alert actions, notes, CSV export and `admin.manage`. Disabled accounts and changed session versions invalidate existing sessions.

## API contract

Monitor base path is `/api/v1/adwiser`. The 24 operations are:

- Session: `POST`, `GET`, `DELETE /session`.
- Administration: `GET/POST /admin/users`, `POST /admin/users/{id}`, `POST /admin/users/{id}/delete`, `GET /admin/roles`, and `POST /admin/roles/{role}`.
- Views: `GET /overview`, `/aps`, `/aps/{id}`, `/clients`, `/clients/{id}`, `/flows`, `/flows/{id}`, `/alerts`, `/alerts/{id}`, `/scheduler`, `/events`.
- Actions: `POST /alerts/{id}/ack`, `/alerts/{id}/resolve`, `/alerts/{id}/notes`, and `/events/{id}/notes`.

Monitor views accept `site` and `range` (`live`, `15m`, `1h`, `6h`, `24h`, `7d`, `custom`). Custom `from`/`to` values are UTC epoch milliseconds. Results use `{ "meta": ..., "data": ... }`; `null` means unavailable, never zero. Clients send `credentials: 'include'`. JSON actions require `Content-Type: application/json`. `/scheduler` requires `scheduler.view`.

Signal base path is `/api/v1`: `GET /filters`, `GET /dashboard/performance` and `GET /stream/performance`. The last is SSE: it emits `config`, then a `snapshot` every ten seconds, or `unavailable`. Signal is intentionally read-only and currently public, so expose it only on an appropriate network.

Interactive signatures are available at `/docs` and `/openapi.json`. See `docs/api-guide.md` for client behaviour and error handling.

## Data ownership and workers

InfluxDB contains raw 20 ms telemetry and ingestion-owned health measurements. Historical API queries select raw rows and time-bucket them at request time. There are deliberately no roll-ups or automatic retention policies in this repository. Long ranges therefore depend on raw-data availability and can be expensive.

PostgreSQL stores sites, floors, AP/radio/client/flow inventory, SLA classes, users, sessions, permissions, rules, alert lifecycle, events/notes and sampled schedule versions. Inventory reconciliation runs every 60 seconds. Alert evaluation runs every ten seconds under an advisory lock; missing telemetry does not clear a condition, and a partial unique index prevents duplicate open alerts.

The schedule worker recovers recent `schedule_snapshot` rows at startup, then uses an Influx timestamp cursor so large JSON payloads are not reread on every poll. It rejects malformed dimensions, out-of-bounds allocations, overlaps on one radio, time/slot disagreement, and references absent from current inventory. Exact `(site_id, run_id, schedule_ver)` duplicates are ignored.

The Scheduler response couples version metadata and allocations from the same stored row. The simulation has parallel radios, while the immutable dashboard has one row per AP; the API therefore selects and explicitly labels one representative radio per AP. It never serializes concurrent radio allocations into a false sequential timeline. Full radio allocations remain in PostgreSQL.

Signal snapshots use an eight-second cache and per-key lock to coalesce concurrent requests. A failed refresh may serve cached data for up to five minutes with stale metadata; Monitor responses are not cached and carry `Cache-Control: no-store`.

## Run and operate

```bash
cd /home/shaurya/Downloads/adwiser-backend
env -u INFLUX_TOKEN .venv/bin/uvicorn app.main:app \
  --host 127.0.0.1 --port 3001

curl -i http://127.0.0.1:3001/health
curl -i http://127.0.0.1:3001/ready
curl -i http://127.0.0.1:3001/api/v1/filters
```

Unset a stale shell `INFLUX_TOKEN` when `.env` should be authoritative. Startup checks PostgreSQL and InfluxDB; telemetry routes honestly report unavailability if InfluxDB cannot be reached. SIGINT/SIGTERM stops workers, closes the HTTP client and drains the PostgreSQL pool.

For another machine, bind Uvicorn to `0.0.0.0` only behind a firewall or reverse proxy, point database variables at actual remote addresses, configure explicit CORS origins, and use HTTPS so session cookies remain protected. See `docs/deployment.md` for the complete three-device procedure.

## Performance and limits

The live schedule payload averaged about 15.7 KiB (13.2–17.5 KiB observed). At a ten-second snapshot cadence that is about 132 MiB/day of uncompressed JSON before PostgreSQL/Influx overhead; actual storage must be measured on the target filesystem. A loaded-host 20-second dry run completed 1,000 cycles with zero missed slots, 14 deadline overruns, 33 MiB maximum RSS, 43% of one CPU core and 20.66 seconds wall time. This is a short observation, not a sustained guarantee.

Known limits: Wi-Fi and controller measurements are synthetic; raw history has no roll-up tier; Signal is public; ZeroMQ transport is not durable; AP channel and flow five-tuple remain unavailable until emitted/stored; the frontend can show only a representative radio; and floor-plan display size cannot be capped through backend metadata without changing physical dimensions. The protected dashboard was therefore left unchanged. See `docs/architecture.md`, `docs/scheduler.md`, `docs/telemetry-mapping.md`, and `docs/deployment.md`.

Troubleshooting priorities are `/health`, backend logs, PostgreSQL connectivity, Influx authentication/database name, inventory worker counts, scheduler worker rejections, generator/ingestion clocks, and firewall reachability. Never fix a missing metric by substituting an arbitrary constant.
<<<<<<< HEAD
=======
- Monitor uses `/api/v1/adwiser` and the HttpOnly `adw_session` cookie. Its views return `meta` and `data`. Custom time ranges use epoch milliseconds, and unavailable measurements are represented by `null`. Mutating endpoints accept JSON and enforce role permissions.
- Signal uses `/api/v1/filters`, `/api/v1/dashboard/performance`, and `/api/v1/stream/performance`. These routes are public and read-only. The stream emits `config`, then `snapshot` or `unavailable`. Signal may serve recent cached data with stale metadata.
- Live Monitor clients connect to `/api/v1/adwiser/live` with a valid session cookie and an exact trusted `WS_ALLOWED_ORIGINS` origin. The server sends `ready`. The client sends a JSON command such as `{"type":"subscribe","path":"/overview?range=live"}`. Updates contain `type`, `path`, `payload`, and `intervalMs`. Send `{"type":"unsubscribe"}` to leave the screen. Supported screens are overview, AP and client lists/details, flows and flow detail, scheduler, and alerts. The legacy overview endpoint is `/api/v1/adwiser/ws/overview`.
- WebSocket refresh defaults to 5 seconds or 1 second for live views with `resolution.1s`. Limits are configured in `.env.example`. The channel manager is process-local, so the launcher uses a single worker.
- The API queries raw InfluxDB telemetry and builds historical buckets on demand. The schedule worker saves sampled snapshots, so some intermediate versions may be absent. Scheduler version metadata and its timeline come from the same snapshot. The dashboard shows one labelled representative radio per AP, while PostgreSQL stores all radios in that snapshot.
>>>>>>> Stashed changes
=======

## Generalized WebSocket live updates

See [the live subscription protocol](docs/live-updates.md) for the nine-screen API, configuration, permissions and local verification.
>>>>>>> d8707f611b434290fb51d9f4a0ff5fdf59127082
