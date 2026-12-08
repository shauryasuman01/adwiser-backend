# ADWISER Backend

FastAPI backend for monitoring Wi-Fi networks, clients, flows,
scheduling, alerts and historical telemetry.

## Installation

Install ingestion before installing the backend.

```bash
bash install.sh
```

The installer handles system prerequisites, Python dependencies,
PostgreSQL provisioning, SQL migrations and administrator setup.

## Service Management

```bash
bash start.sh
bash stop.sh
```

Manual execution:

```bash
source .venv/bin/activate
python -m uvicorn app.main:app --host 127.0.0.1 --port 3001
```

## Configuration

Configure environment variables using `.env.example`.

| Component | Default |
|---|---|
| Backend port | 3001 |
| PostgreSQL port | 5433 |
| PostgreSQL database | adwiser_config_v3 |
| InfluxDB port | 8182 |
| InfluxDB database | adwiser_raw_v3 |
| Initial site | site-01 |
| Initial floor | floor-01 |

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
├── tests/
├── requirements.txt
├── .env.example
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
| db.py | Database connections and inventory |
| auth.py | Authentication and administration |
| api.py | Monitoring APIs |
| history.py | Historical queries, charts and CSV |
| workers.py | Inventory, schedule and alert workers |
| live.py | WebSocket communication |

## Database Migrations

Apply migrations 001 through 009 in numeric order.

Migration 008 initialises the pilot site and floor.
AP locations are managed separately by administrators.

## API Documentation

- Swagger: http://127.0.0.1:3001/docs
- OpenAPI: http://127.0.0.1:3001/openapi.json
- Health: http://127.0.0.1:3001/health
- Readiness: http://127.0.0.1:3001/ready