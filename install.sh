#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

# Shared ADWISER prerequisite installer.
# Source this file from install.sh.

adwiser_fail() {
    echo "ERROR: $*" >&2
    exit 1
}

# Installation is automatic after invoking install.sh. sudo may prompt.
adwiser_approve() { printf '%s\n' "$1"; }

adwiser_ubuntu_ok() (
    [[ -r /etc/os-release ]] || exit 1
    source /etc/os-release
    [[ "$ID" == ubuntu ]]
)

adwiser_apt_install() {
    adwiser_ubuntu_ok || adwiser_fail "Automatic APT setup requires Ubuntu."
    command -v sudo >/dev/null || adwiser_fail "sudo is required."
    sudo apt-get update
    sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-remove "$@"
    hash -r
}

adwiser_python_ok() {
    local p="${1:-${PYTHON_BIN:-python3.12}}"
    command -v "$p" >/dev/null 2>&1 && "$p" -c 'import sys, venv, ensurepip; assert sys.version_info[:2] == (3,12)' >/dev/null 2>&1
}

adwiser_prepare_python() {
    local p uv installer managed="$HOME/.local/share/adwiser/uv/bin"
    if [[ -n "${PYTHON_BIN:-}" ]] && adwiser_python_ok "$PYTHON_BIN"; then
        export PYTHON_BIN
        return
    fi
    if [[ -n "${PYTHON_BIN:-}" && "$PYTHON_BIN" != python3.12 ]]; then
        adwiser_fail "Custom PYTHON_BIN is incompatible; use Python 3.12 or unset PYTHON_BIN."
    fi
    if adwiser_python_ok python3.12; then
        export PYTHON_BIN="$(command -v python3.12)"
        return
    fi
    if command -v python3.12 >/dev/null && apt-cache show python3.12-venv >/dev/null 2>&1; then
        adwiser_apt_install python3.12-venv
        if adwiser_python_ok python3.12; then
            export PYTHON_BIN="$(command -v python3.12)"
            return
        fi
    fi
    if command -v uv >/dev/null; then uv="$(command -v uv)"; else uv="$managed/uv"; fi
    if [[ ! -x "$uv" ]]; then
        mkdir -p "$managed"
        installer="$(mktemp)"
        if ! curl -fsSL --retry 3 https://astral.sh/uv/0.13.10/install.sh -o "$installer" || ! env UV_INSTALL_DIR="$managed" UV_NO_MODIFY_PATH=1 sh "$installer"; then
            rm -f "$installer"
            adwiser_fail "Could not install uv."
        fi
        rm -f "$installer"
    fi
    "$uv" python install 3.12 --no-bin
    p="$("$uv" python find --managed-python 3.12)"
    adwiser_python_ok "$p" || adwiser_fail "Managed Python 3.12 failed verification."
    export PYTHON_BIN="$p"
    export PATH="$(dirname "$p"):$PATH"
    hash -r
}

# Check Node.js and npm.
adwiser_node_ok() {

    command -v node >/dev/null 2>&1 &&
        command -v npm >/dev/null 2>&1 &&
        node -e '
process.exit(
    Number(process.versions.node.split(".")[0]) >= 24
    ? 0 : 1
)
' >/dev/null 2>&1 &&
        npm --version >/dev/null 2>&1
}

# Use existing Node.js or ADWISER-managed Node.js.
adwiser_use_node() {

    if adwiser_node_ok; then
        return 0
    fi

    export PATH="$HOME/.local/share/adwiser/node24/bin:$PATH"

    hash -r

    adwiser_node_ok
}

# Install Node.js 24 LTS locally for the current user.
adwiser_install_node() (

    set -Eeuo pipefail

    local parent="$HOME/.local/share/adwiser"
    local destination="$parent/node24"
    local arch
    local archive
    local checksum
    local version
    local temp_dir

    adwiser_approve "Download and install Node.js 24 LTS."

    case "$(uname -m)" in
        x86_64)  arch="x64" ;;
        aarch64) arch="arm64" ;;
        *) adwiser_fail "Unsupported Node.js architecture." ;;
    esac

    if [[ -e "$destination" ]]; then
        adwiser_fail "Existing managed Node.js installation is invalid."
    fi

    mkdir -p "$parent"

    temp_dir="$(mktemp -d "$parent/.node-install.XXXXXX")"

    trap 'rm -rf -- "$temp_dir"' EXIT

    cd "$temp_dir"

    echo "Retrieving Node.js release information..."

    curl -fsSL --retry 3 \
        https://nodejs.org/dist/latest-v24.x/SHASUMS256.txt \
        -o SHASUMS256.txt

    read -r checksum archive < <(
        awk -v arch="$arch" '
            $2 ~ ("^node-v24\\.[0-9]+\\.[0-9]+-linux-" arch "\\.tar\\.xz$") {
                print $1, $2
                exit
            }
        ' SHASUMS256.txt
    )

    [[ "$checksum" =~ ^[a-fA-F0-9]{64}$ ]] ||
        adwiser_fail "Invalid Node.js release checksum."

    version="${archive#node-}"
    version="${version%-linux-${arch}.tar.xz}"

    echo "Downloading Node.js $version..."

    curl -fsSL --retry 3 \
        "https://nodejs.org/dist/$version/$archive" \
        -o "$archive"

    echo "Verifying download checksum..."

    printf '%s  %s\n' "$checksum" "$archive" |
        sha256sum -c -

    mkdir extracted

    tar -xJf "$archive" \
        -C extracted \
        --strip-components=1

    mv extracted "$destination"

    "$destination/bin/node" --version

    echo "Node.js installed successfully."

)

# Install and configure local Docker Engine.
adwiser_prepare_docker() {

    if ! command -v docker >/dev/null 2>&1; then

        adwiser_apt_install docker.io

    fi

    # These installers expect a local Docker Engine.
    if [[ -n "${DOCKER_HOST:-}" &&
          "$DOCKER_HOST" != "unix:///var/run/docker.sock" ]]; then

        adwiser_fail "Remote Docker endpoint detected."

    fi

    if [[ "$(docker context show)" != "default" ||
          "$(docker context inspect default --format '{{.Endpoints.docker.Host}}')" != "unix:///var/run/docker.sock" ]]; then
        adwiser_fail "Select the local default Docker context."
    fi

    if timeout 15s docker info >/dev/null 2>&1; then

        echo "Docker is installed and accessible."
        return 0

    fi

    # Start Docker if its service is stopped.
    if ! systemctl is-active --quiet docker; then

        adwiser_approve "Start the local Docker service."

        sudo systemctl enable --now docker

    fi

    if timeout 15s docker info >/dev/null 2>&1; then

        echo "Docker is accessible."
        return 0

    fi

    # Confirm Docker works with administrator privileges.
    if ! sudo timeout 15s docker \
        --host unix:///var/run/docker.sock \
        info >/dev/null 2>&1; then

        adwiser_fail "Docker daemon is unavailable. Check systemctl status docker."

    fi

    local current_user
    current_user="$(id -un)"

    getent group docker >/dev/null ||
        adwiser_fail "Docker group does not exist."

    if [[ "$(stat -c '%G' /var/run/docker.sock)" != "docker" ]]; then
        adwiser_fail "Unexpected Docker socket permissions."
    fi

    # Add user only if not already a group member.
    if ! id -nG "$current_user" |
        tr ' ' '\n' |
        grep -qx docker; then

        if [[ "${ADWISER_ALLOW_DOCKER_GROUP:-0}" != 1 ]]; then
            adwiser_fail "Docker group access is root-equivalent. Re-run with ADWISER_ALLOW_DOCKER_GROUP=1 to authorize adding your user."
        fi

        sudo usermod -aG docker "$current_user"

    fi

    echo
    echo "Docker permissions require a new login session."
    echo "Execute:"
    echo
    echo "    newgrp docker"
    echo "    bash install.sh"
    echo
    echo "Alternatively, log out and log back in."

    exit 1
}

# Main prerequisite function.
adwiser_prerequisites() {

    local role="${1:-}"
    local packages=()

    if [[ "$EUID" -eq 0 ]]; then
        adwiser_fail "Run install.sh as a normal user, not with sudo."
    fi

    case "$role" in
        generator|ingestion|backend|dashboard) ;;
        *) adwiser_fail "Invalid repository role: $role" ;;
    esac

    echo
    echo "======================================"
    echo " ADWISER System Prerequisites"
    echo " Repository: $role"
    echo "======================================"

    # Common prerequisites.
    command -v git >/dev/null 2>&1 ||
        packages+=(git)

    command -v flock >/dev/null 2>&1 ||
        packages+=(util-linux)

    adwiser_ubuntu_ok || adwiser_fail "This installer targets Ubuntu."

    # Download and TLS tools, also needed for managed Python.
    command -v curl >/dev/null 2>&1 || packages+=(curl)
    if ! dpkg-query -W -f='${Status}' ca-certificates 2>/dev/null | grep -q 'install ok installed'; then
        packages+=(ca-certificates)
    fi

    # Node.js extraction dependency.
    if [[ "$role" == "dashboard" ]]; then

        if ! adwiser_use_node; then

            command -v xz >/dev/null 2>&1 ||
                packages+=(xz-utils)

        fi

    fi

    # Install missing system dependencies.
    if (( ${#packages[@]} > 0 )); then

        adwiser_apt_install "${packages[@]}"

    else

        echo "Required system packages already available."

    fi

    # Verify Python.
    if [[ "$role" != "dashboard" ]]; then

        adwiser_prepare_python
        "$PYTHON_BIN" --version
        # Do not silently reuse a virtualenv from a different Python release.
        if [[ -d .venv ]] && ! adwiser_python_ok .venv/bin/python; then
            adwiser_fail "Existing .venv is incompatible; stop the service, rename .venv, then rerun install.sh."
        fi

    fi

    # Docker is required by ingestion and backend.
    if [[ "$role" == "ingestion" ||
          "$role" == "backend" ]]; then

        adwiser_prepare_docker

        docker --version

    fi

    # Node.js is required by dashboard.
    if [[ "$role" == "dashboard" ]]; then

        if ! adwiser_use_node; then

            adwiser_install_node

            adwiser_use_node ||
                adwiser_fail "Node.js installation verification failed."

        fi

        echo "Node.js: $(node --version)"
        echo "npm: $(npm --version)"

    fi

    echo
    echo "All system prerequisites verified."
    echo "======================================"
    echo
}


adwiser_prerequisites backend

umask 077

PYTHON_BIN="${PYTHON_BIN:-python3.12}"

INGESTION_DIR="${INGESTION_DIR:-$HOME/adwiser-ingestion}"

mkdir -p .adwiser-runtime

exec 9>.adwiser-runtime/lock
flock -x 9

echo "======================================"
echo "     ADWISER Backend Installation"
echo "======================================"

# 1. Check prerequisites
echo "[1/8] Checking prerequisites..."

for cmd in "$PYTHON_BIN" docker curl; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
        echo "ERROR: Missing prerequisite: $cmd"
        exit 1
    fi
done

docker info >/dev/null

for file in requirements.txt .env.example \
    app/main.py app/auth.py; do

    if [[ ! -f "$file" ]]; then
        echo "ERROR: Missing $file"
        exit 1
    fi
done

if [[ ! -f "$INGESTION_DIR/.env" ]]; then
    echo "ERROR: Ingestion configuration not found."
    echo "Install ADWISER Ingestion first."
    exit 1
fi

# Prevent credentials from being committed
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then

    if git ls-files --error-unmatch .env >/dev/null 2>&1; then
        echo "ERROR: .env is tracked by Git."
        exit 1
    fi

    if ! git check-ignore -q .env; then
        echo "ERROR: Add .env to .gitignore first."
        exit 1
    fi
fi

# 2. Create virtual environment
echo "[2/8] Preparing virtual environment..."

if [[ ! -x .venv/bin/python ]]; then
    "$PYTHON_BIN" -m venv .venv
else
    echo "Virtual environment already exists."
fi

# 3. Install dependencies
echo "[3/8] Installing dependencies..."

.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip check

# 4-7. Configure PostgreSQL, credentials and migrations
.venv/bin/python - "$INGESTION_DIR" "$@" <<'PY'

import asyncio
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time

from pathlib import Path

import asyncpg
import httpx

from dotenv import dotenv_values

CONTAINER = "adwiser-postgres"
IMAGE = "postgres:17"
VOLUME = "adwiser-postgres-data"
DATA_DIR = "/var/lib/postgresql/data"

DB_NAME = "adwiser_config_v3"
DB_USER = "adwiser"
DB_HOST = "127.0.0.1"
DB_PORT = 5433


# Immutable checksums of the legacy migration chain.
# Retained solely to verify existing installations during baseline adoption.
LEGACY_MIGRATIONS = {
    "014_remove_schedule_storage.sql": "6807677f1977085e278ba78d72267aa35e59857ddac71d30f0086669e3246d51",
    "013_architecture_upgrade.sql": "ba845f11e8a4a6b4379f5e30d796b0c4c2ba1c901d9ef1cf3fd1f440c4910fb8",
    "012_client_lifecycle.sql": "25c2bd313745d17774b91a781bb49b714a4933965c1bd98effd6abd0adadd9d5",
    "011_physical_ap_location.sql": "22e3ba1774ca4e44e85f4e5c784b529ef716f5f3de6287c7c6b6271ce1c7f04f",
    "010_physical_ap.sql": "cf0a8e9076b8e4a5ba9c3d5e5ab1d348d9902d4420d78f2012da0c6174816d2b",
    "001_inventory.sql":
        "ced47c8490e6003d7e004d634f05f7b752ee64b6a42c8f881a0f395793d1f147",
    "002_authentication.sql":
        "901764c91ade54589ca765833b6f834277eb5b4397055fc4a485d2b2b2cd2013",
    "003_sessions.sql":
        "5cbb8b5b287afbb302dfa053e7373bab00ccd30f267fc839018ba6c2180d74dc",
    "004_audit_alert_base.sql":
        "4c586bfcc243d2212319093816e9c882bb97d31dbd6cb9ad5df196e7b8f325f6",
    "005_notes_schedule.sql":
        "aa9187d0039503217b70d315e33f9999e2a10a731b370b826565191204b412fc",
    "006_alert_rules.sql":
        "d29261d7d516accc87ce7debe9d5fd9d3911f8b2e0630106b840ec588b276a18",
    "007_login_throttle.sql":
        "1f995d47536a2f984cf22c05e213dd8565847761ffe7d41d794c6f646acd0fb1",
    "008_pilot_demo_floor.sql":
        "575b910edc79b7db1c09240074be8fbefc495ada484f3c73ed6dac2f4c88ac59",
    "009_schedule_run_identity.sql":
        "23e60d4c7400cc25ec75936a74eb9af8296feae35e4a02b82916e5d0b4eef803",
}

ingestion_dir = Path(sys.argv[1])

args = sys.argv[2:]

if args:
    sys.exit("Usage: bash install.sh")


def docker(*args, env=None):
    return subprocess.run(
        ["docker", *args],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        env=env,
    ).stdout.strip()


def exists(resource_type, name):
    return subprocess.run(
        ["docker", resource_type, "inspect", name],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    ).returncode == 0


def valid_secret(value):
    return bool(
        value
        and not value.startswith("replace-with-")
        and not value.startswith("YOUR_")
    )


# 4. Read existing configuration
print("[4/8] Preparing configuration...", flush=True)

env_path = Path(".env")

if not env_path.exists():
    env_path.write_text(
        Path(".env.example").read_text()
    )

env_path.chmod(0o600)

backend = dotenv_values(
    env_path, interpolate=False
)

ingestion = dotenv_values(
    ingestion_dir / ".env",
    interpolate=False,
)

influx_url = ingestion.get("INFLUXDB3_URL")
influx_database = ingestion.get("INFLUXDB3_DATABASE")
influx_token = ingestion.get("INFLUXDB3_AUTH_TOKEN")

if not influx_url or not influx_database:
    sys.exit("ERROR: Missing InfluxDB configuration.")

if influx_database != "adwiser_raw_v3":
    sys.exit("ERROR: Expected InfluxDB database adwiser_raw_v3.")

if not valid_secret(influx_token):
    sys.exit("ERROR: Invalid ingestion token.")

# Refuse to modify non-default PostgreSQL setups
expected = {
    "PG_HOST": DB_HOST,
    "PG_PORT": str(DB_PORT),
    "PG_DATABASE": DB_NAME,
    "PG_USER": DB_USER,
}

for key, value in expected.items():
    if backend.get(key) not in (None, "", value):
        sys.exit(
            f"ERROR: Non-default PostgreSQL setting: {key}"
        )

container_exists = exists("container", CONTAINER)
volume_exists = exists("volume", VOLUME)

pg_password = backend.get("PG_PASSWORD")

if not valid_secret(pg_password):

    if container_exists or volume_exists:
        sys.exit(
            "ERROR: Existing PostgreSQL storage found, "
            "but its password is missing from .env. "
            "Restore the original password."
        )

    pg_password = secrets.token_hex(32)

    print("Secure PostgreSQL password generated.")

else:
    print("Reusing existing PostgreSQL password.")

# Preserve an existing separate read token when possible.
old_token = backend.get("INFLUX_TOKEN")

if (
    valid_secret(old_token)
    and backend.get("INFLUX_URL") == influx_url
    and backend.get("INFLUX_DATABASE") == influx_database
):
    influx_token = old_token

settings = {
    "HOST": "127.0.0.1",
    "PORT": "3001",
    **expected,
    "PG_PASSWORD": pg_password,
    "INFLUX_URL": influx_url,
    "INFLUX_DATABASE": influx_database,
    "INFLUX_TOKEN": influx_token,
    "CORS_ORIGINS": backend.get("CORS_ORIGINS")
        or "http://localhost:5173",
}

# Save configuration atomically without printing secrets
lines = [
    line
    for line in env_path.read_text().splitlines()
    if not any(
        re.match(
            r"^\s*(export\s+)?" + key + r"\s*=",
            line,
        )
        for key in settings
    )
]

for key, value in settings.items():
    lines.append(
        key + "=" + json.dumps(value)
    )

with tempfile.NamedTemporaryFile(
    mode="w",
    dir=".",
    delete=False,
) as f:
    f.write("\n".join(lines) + "\n")
    temp_path = Path(f.name)

temp_path.chmod(0o600)
os.replace(temp_path, env_path)

# Override stale shell environment variables
os.environ.update(settings)

print("Backend .env configured securely.")

# 5. Create or reuse PostgreSQL
print("[5/8] Preparing PostgreSQL...", flush=True)

if not container_exists:

    docker("volume", "create", VOLUME)

    # Pass password through environment, not command arguments
    docker_env = os.environ.copy()

    docker_env.update({
        "POSTGRES_USER": DB_USER,
        "POSTGRES_PASSWORD": pg_password,
        "POSTGRES_DB": DB_NAME,
    })

    docker(
        "run", "-d",
        "--name", CONTAINER,
        "--restart", "unless-stopped",
        "-e", "POSTGRES_USER",
        "-e", "POSTGRES_PASSWORD",
        "-e", "POSTGRES_DB",
        "-p", "127.0.0.1:5433:5432",
        "-v", f"{VOLUME}:{DATA_DIR}",
        IMAGE,
        env=docker_env,
    )

    print("PostgreSQL container created.")

else:

    info = json.loads(
        docker("inspect", CONTAINER)
    )[0]

    mount_ok = any(
        m.get("Name") == VOLUME
        and m["Destination"] == DATA_DIR
        for m in info["Mounts"]
    )

    bindings = info["HostConfig"][
        "PortBindings"
    ].get("5432/tcp", [])

    port_ok = any(
        b["HostIp"] == DB_HOST
        and b["HostPort"] == str(DB_PORT)
        for b in bindings
    )

    if not mount_ok or not port_ok:
        sys.exit(
            "ERROR: Unexpected PostgreSQL container configuration."
        )

    if not info["State"]["Running"]:
        docker("start", CONTAINER)

    print("Reusing existing PostgreSQL container.")


async def connect_postgres(database=DB_NAME):

    deadline = time.monotonic() + 60

    while True:

        try:
            return await asyncpg.connect(
                host=DB_HOST,
                port=DB_PORT,
                user=DB_USER,
                password=pg_password,
                database=database,
                timeout=5,
            )

        except (
            OSError,
            asyncio.TimeoutError,
            asyncpg.CannotConnectNowError,
        ):

            if time.monotonic() >= deadline:
                raise RuntimeError(
                    "PostgreSQL did not become ready."
                )

            await asyncio.sleep(1)


# Baseline files are applied in this order, in a single transaction.
BASELINE_FILES = ("schema.sql", "seed.sql")
EXPECTED_TABLES = {
    "site", "floor", "physical_ap", "ap", "client", "sla_class", "flow",
    "app_user", "role_permission", "user_session", "alert_rule", "alert",
    "event", "alert_note", "event_note", "login_failure",
    "client_association_state", "client_identity_history",
}
LEDGER = "adwiser_install_migration"


def load_baseline():
    directory = Path("database")
    files = {p.name: p for p in directory.glob("*.sql")}
    if not set(BASELINE_FILES) <= files.keys():
        raise RuntimeError("Missing schema.sql or seed.sql.")

    # During transition, reviewed legacy files may still be present.
    # They are never executed by this installer.
    for name in files.keys() - set(BASELINE_FILES):
        digest = hashlib.sha256(files[name].read_bytes()).hexdigest()
        if LEGACY_MIGRATIONS.get(name) != digest:
            raise RuntimeError(f"Unexpected or changed SQL file: {name}")

    baseline = {}
    for name in BASELINE_FILES:
        raw = files[name].read_bytes()
        match = re.fullmatch(
            r"\s*BEGIN\s*;([\s\S]*)COMMIT\s*;\s*",
            raw.decode("utf-8"),
            flags=re.IGNORECASE,
        )
        if not match:
            raise RuntimeError(f"Unsupported SQL layout: {name}")
        baseline[name] = (hashlib.sha256(raw).hexdigest(), match.group(1))
    return baseline


async def public_tables(conn):
    rows = await conn.fetch("""
        SELECT c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public'
          AND c.relkind IN ('r','p','f','v','m')
    """)
    return {row["relname"] for row in rows}


async def verify_baseline_objects(conn):
    actual = await public_tables(conn)
    expected = EXPECTED_TABLES | {LEDGER}
    if actual != expected:
        raise RuntimeError(
            "Unexpected database structure. "
            f"Missing: {sorted(expected-actual)}; "
            f"Unexpected: {sorted(actual-expected)}. "
            "Database requires manual review."
        )

    trigger_ok = await conn.fetchval("""
        SELECT EXISTS (
            SELECT 1
            FROM pg_trigger t
            JOIN pg_proc p ON p.oid=t.tgfoid
            JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE t.tgrelid='public.client'::regclass
              AND t.tgname='client_identity_history_trigger'
              AND NOT t.tgisinternal
              AND t.tgenabled IN ('O','A')
              AND p.proname='record_client_identity_history'
              AND n.nspname='public'
        )
    """)
    if not trigger_ok:
        raise RuntimeError("Client identity history trigger is missing or disabled.")


async def migrate(conn):
    baseline = load_baseline()
    expected_hashes = {
        name: digest for name, (digest, _) in baseline.items()
    }

    await conn.execute("SELECT pg_advisory_lock(729318640)")
    try:
        async with conn.transaction():
            tables = await public_tables(conn)

            if not tables:
                # Do not initialize over a partially populated schema
                # containing non-table objects left by another deployment.
                has_other_objects = await conn.fetchval("""
                    SELECT EXISTS (
                        SELECT 1 FROM pg_class c
                        JOIN pg_namespace n ON n.oid=c.relnamespace
                        WHERE n.nspname='public'
                    ) OR EXISTS (
                        SELECT 1 FROM pg_proc p
                        JOIN pg_namespace n ON n.oid=p.pronamespace
                        WHERE n.nspname='public'
                    ) OR EXISTS (
                        SELECT 1 FROM pg_type t
                        JOIN pg_namespace n ON n.oid=t.typnamespace
                        WHERE n.nspname='public'
                    )
                """)
                if has_other_objects:
                    raise RuntimeError("Database is not an empty public schema.")

                await conn.execute("""
                    CREATE TABLE adwiser_install_migration (
                        filename TEXT PRIMARY KEY,
                        sha256 TEXT NOT NULL,
                        applied_at TIMESTAMPTZ DEFAULT now()
                    )
                """)
                for name in BASELINE_FILES:
                    digest, sql = baseline[name]
                    await conn.execute(sql)
                    await conn.execute("""
                        INSERT INTO adwiser_install_migration
                            (filename, sha256) VALUES ($1,$2)
                    """, name, digest)

                await verify_baseline_objects(conn)
                print("Initialized PostgreSQL from schema.sql and seed.sql.")
                return

            if LEDGER not in tables:
                raise RuntimeError(
                    "Existing database has no migration ledger. "
                    "Automatic initialization refused."
                )

            records = await conn.fetch("""
                SELECT filename, sha256 FROM adwiser_install_migration
            """)
            applied = {row["filename"]: row["sha256"] for row in records}

            # A database is accepted only with one of three exact histories:
            # 1. complete legacy chain, 2. baseline, 3. both after adoption.
            both = {**LEGACY_MIGRATIONS, **expected_hashes}

            if applied == LEGACY_MIGRATIONS:
                await verify_baseline_objects(conn)
                # Record the baseline without replaying DDL or seed data.
                # All existing accounts, roles, rules and locations remain.
                for name in BASELINE_FILES:
                    await conn.execute("""
                        INSERT INTO adwiser_install_migration
                            (filename, sha256) VALUES ($1,$2)
                    """, name, expected_hashes[name])
                print("Verified complete legacy history; recorded baseline.")

            elif applied == expected_hashes or applied == both:
                await verify_baseline_objects(conn)
                print("Database baseline already recorded; no SQL replayed.")

            else:
                raise RuntimeError(
                    "Migration history is incomplete, unexpected or changed. "
                    "Use the original installer for pending legacy migrations "
                    "or review the database before continuing."
                )

    finally:
        await conn.execute("SELECT pg_advisory_unlock(729318640)")


async def setup():

    # 6. Verify both database connections
    print("[6/8] Verifying database connections...")

    async with httpx.AsyncClient(timeout=10) as client:

        response = await client.get(
            influx_url.rstrip("/") + "/api/v3/query_sql",
            params={
                "db": influx_database,
                "q": "SELECT 1 AS healthy",
                "format": "json",
            },
            headers={
                "Authorization": "Bearer " + influx_token
            },
        )

        if response.status_code != 200:
            raise RuntimeError(
                f"InfluxDB returned HTTP {response.status_code}"
            )

    print("InfluxDB connection successful.")

    maintenance = await connect_postgres("postgres")
    try:
        await maintenance.execute(
            "SELECT pg_advisory_lock(729318640)"
        )
        exists = await maintenance.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname=$1)",
            DB_NAME
        )
        if not exists:
            await maintenance.execute(
                "CREATE DATABASE adwiser_config_v3"
            )
    finally:
        await maintenance.close()

    conn = await connect_postgres()

    try:
        print("PostgreSQL connection successful.")

        # 7. Initialize or verify the consolidated database baseline
        print("[7/8] Verifying database baseline...")

        await migrate(conn)

        existing_admin = await conn.fetchval("""
            SELECT EXISTS (
                SELECT 1 FROM app_user
                WHERE role = 'superadmin'
            )
        """)

        active_admin = await conn.fetchval("""
            SELECT EXISTS (
                SELECT 1 FROM app_user
                WHERE role = 'superadmin'
                AND active = true
            )
        """)

        if existing_admin and not active_admin:
            raise RuntimeError(
                "A Super Admin exists but is inactive."
            )

        Path(".adwiser-runtime/admin-required").write_text(
            "no" if active_admin else "yes"
        )

    finally:
        await conn.close()


try:
    asyncio.run(setup())

except RuntimeError as exc:
    sys.exit(f"ERROR: {exc}")

except Exception as exc:
    sys.exit(
        f"ERROR: Database setup failed: {type(exc).__name__}. "
        "Check configuration and database logs."
    )

PY

# 8. Create administrator only if required
echo "[8/8] Checking Super Admin account..."

# Remove stale shell values so the backend reads its .env
unset PG_HOST PG_PORT PG_DATABASE PG_USER PG_PASSWORD
unset INFLUX_URL INFLUX_DATABASE INFLUX_TOKEN

if [[ "$(cat .adwiser-runtime/admin-required)" == "yes" ]]; then

    echo "Creating initial Super Admin account..."

    .venv/bin/python -m app.auth

else
    echo "Active Super Admin already exists."
    echo "Existing credentials preserved."
fi

# Verify the administrator exists
ADMIN_OK="$(docker exec adwiser-postgres \
    psql -U adwiser -d adwiser_config_v3 -At \
    -c "SELECT EXISTS (
        SELECT 1 FROM app_user
        WHERE role='superadmin' AND active=true
    );")"

if [[ "$ADMIN_OK" != "t" ]]; then
    echo "ERROR: Active Super Admin verification failed."
    exit 1
fi

rm -f .adwiser-runtime/admin-required

echo
echo "======================================"
echo " Backend installation successful!"
echo "======================================"
echo
echo "PostgreSQL: 127.0.0.1:5433"
echo "Database: adwiser_config_v3"
echo "API: http://127.0.0.1:3001"
echo
echo "Start backend: bash start.sh"
echo "Stop backend:  bash stop.sh"