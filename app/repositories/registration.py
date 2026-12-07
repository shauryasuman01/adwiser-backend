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