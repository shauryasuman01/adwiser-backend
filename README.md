# ADWISER Backend

FastAPI backend for Wi-Fi network monitoring, scheduling visibility, SLA monitoring, alerts and historical telemetry.

## Architecture

- **FastAPI:** REST APIs and WebSocket communication.
- **PostgreSQL:** Configuration, inventory, authentication, alerts and client lifecycle.
- **InfluxDB 3 Core:** Network telemetry and schedule snapshots.

## Installation

Install ADWISER Ingestion before installing the backend.

```bash
bash install.sh
```

The installer manages system prerequisites, Python dependencies, PostgreSQL provisioning, database initialization and administrator setup.

## Service Management

```bash
bash start.sh
bash stop.sh
```

## Configuration

Environment variables are configured through `.env`.

| Component | Default |
|---|---|
| Backend port | 3001 |
| PostgreSQL port | 5433 |
| PostgreSQL database | adwiser_config_v3 |
| InfluxDB port | 8182 |
| InfluxDB database | adwiser_raw_v3 |
| Concurrent InfluxDB queries | 4 |
| Historical access | 7 days |

For the tested deployment, set `INFLUX_MAX_CONCURRENT_QUERIES=2`.

## Project Structure

```text
adwiser-backend/
├── app/
│   ├── __init__.py
│   ├── main.py
│   ├── config.py
│   ├── db.py
│   ├── auth.py
│   ├── api.py
│   ├── history.py
│   ├── workers.py
│   └── live.py
├── database/
│   ├── schema.sql
│   └── seed.sql
├── tests/
├── .env.example
├── .gitignore
├── requirements.txt
├── install.sh
├── start.sh
├── stop.sh
└── README.md
```

## Module Responsibilities

| Module | Responsibility |
|---|---|
| main.py | Application lifecycle |
| config.py | Environment configuration |
| db.py | Database connectivity and inventory synchronization |
| auth.py | Authentication and administration |
| api.py | Network monitoring APIs |
| history.py | Historical queries, aggregation and CSV export |
| workers.py | Inventory, association lifecycle and alert evaluation |
| live.py | WebSocket communication and live updates |

## Database Initialization

- `schema.sql`: Final PostgreSQL tables, indexes, constraints and triggers.
- `seed.sql`: Initial permissions, alert rules, site and floor configuration.

The installer initializes fresh databases and verifies existing database migration history. Existing configuration and records are preserved during baseline adoption.

## API Documentation

- Swagger: http://127.0.0.1:3001/docs
- OpenAPI: http://127.0.0.1:3001/openapi.json
- Health: http://127.0.0.1:3001/health
- Readiness: http://127.0.0.1:3001/ready

## Data Persistence

PostgreSQL and InfluxDB use persistent storage. Stopping the backend does not delete database records.

The seven-day historical API access limit does not automatically delete older InfluxDB telemetry.