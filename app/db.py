# === database/postgres.py ===
import asyncpg

from app import config as env


async def create_pool():

    return await asyncpg.create_pool(
        host=env.PG_HOST,
        port=env.PG_PORT,
        database=env.PG_DATABASE,
        user=env.PG_USER,
        password=env.PG_PASSWORD,
        min_size=1,
        max_size=10,
        timeout=5
    )


async def check_postgres(pool):

    return await pool.fetchval(
        "SELECT current_database()"
    )


# === database/influx.py ===
import httpx

from app import config as env


def create_client():

    return httpx.AsyncClient(
        base_url=env.INFLUX_URL,
        headers={
            "Authorization": f"Bearer {env.INFLUX_TOKEN}",
            "Accept": "application/json"
        },
        timeout=10.0
    )


class InfluxQueryError(RuntimeError):

    def __init__(self, status, body):
        self.status = status

        message = body.lower()

        self.file_limit = (
            "parquet files" in message
            and "file limit" in message
        )

        super().__init__(
            f"InfluxDB query failed: HTTP {status}: "
            f"{body[:1500]}"
        )


async def query_influx(client, sql):

    response = await client.get(
        "/api/v3/query_sql",
        params={
            "db": env.INFLUX_DATABASE,
            "q": sql,
            "format": "json"
        }
    )

    if not response.is_success:
        raise InfluxQueryError(
            response.status_code,
            response.text
        )

    return response.json()


def influx_time(value):

    if value.tzinfo is None:
        raise ValueError("Timezone-aware timestamp required")

    return (
        "TIMESTAMP '"
        + value.astimezone(timezone.utc)
            .isoformat()
            .replace("+00:00", "Z")
        + "'"
    )


def influx_time_filter(start, end):

    return (
        f"time >= {influx_time(start)} "
        f"AND time < {influx_time(end)}"
    )


async def query_influx_window(
    client,
    start,
    end,
    build_sql,
    max_rows=None
):
    """Return a successful bounded prefix and its end timestamp.

    The caller must continue from the returned end timestamp
    to process the remaining interval.
    """

    from datetime import timedelta

    if start >= end:
        raise ValueError("Invalid query time range")

    for attempt in range(21):

        try:

            rows = await query_influx(
                client,
                build_sql(start, end)
            )

            if max_rows is None or len(rows) <= max_rows:
                return rows, end

        except InfluxQueryError as exc:

            if not exc.file_limit:
                raise

        if end - start <= timedelta(milliseconds=1):
            break

        end = start + (end - start) / 2

    raise RuntimeError(
        "Query cannot be safely reduced further"
    )


async def check_influx(client):

    return await query_influx(
        client,
        "SELECT 1 AS healthy"
    )


# === repositories/inventory.py ===
import asyncio



INVENTORY_TABLES = {
    "aps": (
        "ap_inventory",
        ["site_id", "bssid"]
    ),
    "stations": (
        "sta_inventory",
        ["site_id", "mac"]
    ),
    "flows": (
        "flow_inventory",
        ["site_id", "flow_id"]
    )
}


async def get_latest_records(client, table, keys):

    from datetime import timedelta

    partition = ", ".join(keys)

    end = datetime.now(timezone.utc)
    start = end - timedelta(minutes=5)

    latest = {}

    def build_sql(lower, upper):

        where = influx_time_filter(lower, upper)

        return f"""
            SELECT *
            FROM (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY {partition}
                        ORDER BY time DESC
                    ) AS row_num
                FROM {table}
                WHERE {where}
            ) AS ranked
            WHERE row_num = 1
        """

    while start < end:

        rows, covered_end = await query_influx_window(
            client,
            start,
            end,
            build_sql
        )

        for record in rows:

            record.pop("row_num", None)

            key = tuple(record[k] for k in keys)
            previous = latest.get(key)

            if (
                previous is None
                or parse_timestamp(record["time"])
                >= parse_timestamp(previous["time"])
            ):
                latest[key] = record

        start = covered_end

    return list(latest.values())


async def get_inventory(client):

    result = {}

    for name, (table, keys) in INVENTORY_TABLES.items():

        result[name] = await get_latest_records(
            client, table, keys
        )

    return result


# === repositories/registration.py ===
"""Register telemetry inventory in PostgreSQL."""

import hashlib
import json

from datetime import datetime, timezone


def parse_timestamp(value):
    """Convert InfluxDB timestamps into PostgreSQL-compatible datetime."""

    if isinstance(value, datetime):
        timestamp = value
    else:
        timestamp = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(
            tzinfo=timezone.utc
        )

    return timestamp


def sla_key(row):
    """Generate a unique key from site and SLA requirements."""

    return (
        row["site_id"],
        row.get("lat_bound_ms"),
        row.get("min_thpt_mbps"),
        row.get("max_loss_pct"),
        row.get("max_jitter_ms")
    )


async def register_inventory(pool, inventory):

    async with pool.acquire() as conn:

        async with conn.transaction():

            # ==========================================
            # 1. Validate configured sites
            # ==========================================

            known_sites = {
                row["site_id"]
                for row in await conn.fetch(
                    "SELECT site_id FROM site"
                )
            }

            for records in inventory.values():

                for row in records:

                    if row["site_id"] not in known_sites:

                        raise ValueError(
                            f"Unconfigured site: {row['site_id']}"
                        )

            # ==========================================
            # 2. Register access points using BSSID
            # ==========================================

            await conn.executemany("""
                INSERT INTO ap (
                    bssid,
                    site_id,
                    ssid,
                    band,
                    channel,
                    channel_width_mhz,
                    configured_tx_power_dbm,
                    vendor,
                    model,
                    mgmt_ip,
                    fw_version,
                    agent_version
                )

                VALUES (
                    $1::text::macaddr,
                    $2, $3, $4,
                    $5, $6, $7, $8, $9,
                    $10::text::inet,
                    $11, $12
                )

                ON CONFLICT (bssid) DO UPDATE SET

                    ssid = EXCLUDED.ssid,

                    band = EXCLUDED.band,

                    channel = EXCLUDED.channel,

                    channel_width_mhz =
                        EXCLUDED.channel_width_mhz,

                    configured_tx_power_dbm =
                        EXCLUDED.configured_tx_power_dbm,

                    vendor = COALESCE(
                        EXCLUDED.vendor, ap.vendor
                    ),

                    model = COALESCE(
                        EXCLUDED.model, ap.model
                    ),

                    mgmt_ip = COALESCE(
                        EXCLUDED.mgmt_ip, ap.mgmt_ip
                    ),

                    fw_version = COALESCE(
                        EXCLUDED.fw_version, ap.fw_version
                    ),

                    agent_version = COALESCE(
                        EXCLUDED.agent_version, ap.agent_version
                    )

                WHERE ap.site_id = EXCLUDED.site_id

            """, [

                (
                    row["bssid"],
                    row["site_id"],
                    row["ssid"],
                    row["band"],
                    row["channel"],
                    row["channel_width_mhz"],
                    row["configured_tx_power_dbm"],
                    row.get("vendor"),
                    row.get("model"),
                    row.get("mgmt_ip"),
                    row.get("fw_version"),
                    row.get("agent_version")
                )

                for row in inventory["aps"]
            ])


            # Register physical AP identities using base MAC.
            for row in inventory["aps"]:

                base_mac = row.get("base_mac")

                # Support older inventory messages.
                if base_mac is None:
                    continue

                import re

                if (
                    not isinstance(base_mac, str)
                    or not re.fullmatch(
                        r"(?:[0-9a-f]{2}:){5}[0-9a-f]{2}",
                        base_mac
                    )
                    or int(base_mac[:2], 16) & 1
                    or base_mac == "00:00:00:00:00:00"
                ):
                    raise ValueError("Invalid physical AP base MAC")

                site_id = row["site_id"]
                bssid = row["bssid"]

                physical = await conn.fetchval("""
                    INSERT INTO physical_ap (
                        base_mac,
                        site_id
                    )
                    VALUES (
                        $1::text::macaddr,
                        $2
                    )
                    ON CONFLICT (base_mac)
                    DO UPDATE SET
                        site_id = physical_ap.site_id
                    WHERE physical_ap.site_id = EXCLUDED.site_id
                    RETURNING base_mac::text
                """, base_mac, site_id)

                if physical is None:
                    raise ValueError(
                        f"Physical AP belongs to another site: {base_mac}"
                    )

                registered = await conn.fetchval("""
                    UPDATE ap
                    SET base_mac = $3::text::macaddr
                    WHERE site_id = $1
                      AND bssid = $2::text::macaddr
                      AND (
                          base_mac IS NULL
                          OR base_mac = $3::text::macaddr
                      )
                    RETURNING bssid::text
                """, site_id, bssid, base_mac)

                if registered is None:
                    raise ValueError(
                        f"Conflicting physical AP mapping: {bssid}"
                    )


            # ==========================================
            # 3. Register stations using site and MAC
            # ==========================================

            await conn.executemany("""
                INSERT INTO client (
                    site_id,
                    mac,
                    mac_randomised,
                    hostname,
                    device_type,
                    ip,
                    first_seen,
                    last_seen
                )

                VALUES (
                    $1,
                    $2::text::macaddr,
                    $3, $4, $5,
                    $6::text::inet,
                    $7, $7
                )

                ON CONFLICT (site_id, mac) DO UPDATE SET

                    last_seen = GREATEST(
                        client.last_seen,
                        EXCLUDED.last_seen
                    ),

                    first_seen = LEAST(
                        client.first_seen,
                        EXCLUDED.first_seen
                    ),

                    hostname = COALESCE(
                        EXCLUDED.hostname,
                        client.hostname
                    ),

                    ip = COALESCE(
                        EXCLUDED.ip,
                        client.ip
                    ),

                    device_type = EXCLUDED.device_type,

                    mac_randomised = EXCLUDED.mac_randomised

                WHERE client.last_seen IS NULL

                    OR EXCLUDED.last_seen >= client.last_seen

            """, [

                (
                    row["site_id"],
                    row["mac"],
                    row.get("mac_randomised", False),
                    row.get("hostname"),
                    row.get("device_type") or "unknown",
                    row.get("ip"),
                    parse_timestamp(row["time"])
                )

                for row in inventory["stations"]
            ])

            # ==========================================
            # 4. Generate SLA class identifiers
            # ==========================================

            sla_rows = {}

            for row in inventory["flows"]:

                key = sla_key(row)

                class_id = (
                    "generator-"
                    + hashlib.sha256(
                        json.dumps(key).encode()
                    ).hexdigest()[:16]
                )

                sla_rows[key] = class_id

            # ==========================================
            # 5. Register unique SLA classes
            # ==========================================

            for key, class_id in sla_rows.items():

                await conn.execute("""
                    INSERT INTO sla_class (
                        sla_class_id,
                        name,
                        lat_bound_ms,
                        min_thpt_mbps,
                        max_loss_pct,
                        max_jitter_ms
                    )

                    VALUES ($1, $2, $3, $4, $5, $6)

                    ON CONFLICT (sla_class_id) DO UPDATE SET

                        lat_bound_ms =
                            EXCLUDED.lat_bound_ms,

                        min_thpt_mbps =
                            EXCLUDED.min_thpt_mbps,

                        max_loss_pct =
                            EXCLUDED.max_loss_pct,

                        max_jitter_ms =
                            EXCLUDED.max_jitter_ms

                """,

                    class_id,
                    "Generator SLA",
                    key[1],
                    key[2],
                    key[3],
                    key[4]
                )

            # ==========================================
            # 6. Register missing client identities
            # ==========================================

            # Controller flow inventory may arrive before
            # the corresponding station inventory.

            await conn.executemany("""
                INSERT INTO client (
                    site_id,
                    mac,
                    first_seen,
                    last_seen
                )

                VALUES (
                    $1,
                    $2::text::macaddr,
                    NULL,
                    NULL
                )

                ON CONFLICT (site_id, mac) DO NOTHING

            """, [

                (
                    row["site_id"],
                    row["mac"]
                )

                for row in inventory["flows"]
            ])

            # ==========================================
            # 7. Register flows
            # ==========================================

            await conn.executemany("""
                INSERT INTO flow (
                    flow_id,
                    site_id,
                    name,
                    mac,
                    direction,
                    managed,
                    sla_class_id
                )

                VALUES (
                    $1, $2, $3,
                    $4::text::macaddr,
                    $5, $6, $7
                )

                ON CONFLICT (site_id, flow_id) DO UPDATE SET

                    sla_class_id = COALESCE(
                        flow.sla_class_id,
                        EXCLUDED.sla_class_id
                    )

            """, [

                (
                    row["flow_id"],
                    row["site_id"],
                    row["flow_id"],
                    row["mac"],
                    row["direction"],
                    row.get("managed", True),
                    sla_rows[sla_key(row)]
                )

                for row in inventory["flows"]
            ])

    return {

        name: len(records)

        for name, records in inventory.items()
    }
