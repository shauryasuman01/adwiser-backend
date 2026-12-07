"""Monitor S2: AP list. Queries return bounded summaries, not raw point arrays."""
import asyncio
import logging
import os
import json
from collections import Counter, defaultdict

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from app.database.influx import query_influx
from app.middleware.auth import AuthError, require_user
from app.services.session import session_response
from app.routes.overview import now_ms, epoch, number, predicate, scope_window, site_view, status, refresh_seconds
from app.services.ap_health import assess_ap

router = APIRouter(prefix='/api/v1/adwiser', tags=['Monitor'])
logger = logging.getLogger(__name__)
SAMPLE_MS = int(os.getenv('AP_SAMPLE_INTERVAL_MS', '20'))
if SAMPLE_MS <= 0:
    raise ValueError('AP_SAMPLE_INTERVAL_MS must be positive')


def mac_view(value, permissions):
    if value is None:
        return None
    text = str(value)
    return text if 'mac.full' in permissions else f'{text[:2]}:..:{text[-2:]}'


def rate(value):
    # AP TX is downlink, AP RX is uplink; bytes are per sample, not cumulative.
    return None if value is None else float(value) * 8 / (SAMPLE_MS * 1000)


def age(now, value):
    return None if value is None else max(0, (now - epoch(value)) / 1000)


def radio_query(where):
    return f"""
        SELECT * FROM (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY bssid
                    ORDER BY time DESC
                ) AS rn
            FROM ap_radio
            WHERE {where}
        ) AS ranked
        WHERE rn = 1
    """
    
def association_map(rows, now, freshness_s=3):
    """Determine current station associations."""

    seen = {}

    for row in rows:

        timestamp = epoch(row.get('time'))

        if (
            timestamp is None
            or not 0 <= now - timestamp <= freshness_s * 1000
            or row.get('oper_up') is not True
        ):
            continue

        try:
            macs = json.loads(row['associated_macs_json'])

            if (
                not isinstance(macs, list)
                or len(macs) != row.get('n_clients')
            ):
                continue

        except (KeyError, TypeError, ValueError):
            continue

        for mac in macs:

            previous = seen.get(mac)

            if previous is None or timestamp > previous[0]:
                seen[mac] = (
                    timestamp,
                    row['bssid']
                )

            elif (
                timestamp == previous[0]
                and row['bssid'] != previous[1]
            ):
                seen[mac] = (timestamp, None)

    return {
        mac: bssid
        for mac, (_, bssid) in seen.items()
        if bssid is not None
    }

@router.get('/aps')
async def list_aps(request: Request, user=Depends(require_user)):

    db = request.app.state.pg_pool
    client = request.app.state.influx_client

    session = await session_response(db, user)
    permissions = session['permissions']

    now = now_ms()
    window = scope_window(
        request.query_params, permissions, now
    )

    # Retrieve configured sites.
    sites = await db.fetch("""
        SELECT site_id, name, timezone, sla_target_pct
        FROM site
        ORDER BY name, site_id
    """)

    selected = request.query_params.get('site')

    chosen = (
        next(
            (s for s in sites if s['site_id'] == selected),
            None
        )
        if selected is not None
        else (sites[0] if sites else None)
    )

    if chosen is None:
        raise AuthError(
            400 if sites else 503,
            'INVALID_REQUEST' if sites else 'INTERNAL_ERROR',
            'Unknown site.' if sites else 'No sites configured.'
        )

    site = chosen['site_id']

    # Retrieve static AP inventory from PostgreSQL.
    aps = await db.fetch("""
        SELECT
            a.bssid::text AS bssid,
            a.model,
            a.band,
            a.channel,
            a.channel_width_mhz,
            host(a.mgmt_ip) AS ip,
            f.name AS floor_name
        FROM ap a
        LEFT JOIN floor f
            ON f.floor_id = a.floor_id
            AND f.site_id = a.site_id
        WHERE a.site_id = $1
            AND a.retired_at IS NULL
        ORDER BY a.bssid
    """, site)

    # Retrieve configured managed flows.
    managed = await db.fetch("""
        SELECT mac::text AS mac
        FROM flow
        WHERE site_id = $1
            AND retired_at IS NULL
            AND managed IS TRUE
    """, site)

    # Retrieve configured alert thresholds.
    rules = {
        r['rule_id']: r
        for r in await db.fetch("""
            SELECT rule_id, threshold, duration_s,
                   enabled, operator
            FROM alert_rule
            WHERE rule_id IN (
                'r-ap-offline',
                'r-ap-util',
                'r-ap-retry',
                'r-ap-lag'
            )
        """)
    }

    def rule(key, default_threshold, default_duration):
        r = rules.get(key)

        if r is None:
            return default_threshold, default_duration

        if (
            not r['enabled']
            or r['threshold'] is None
            or r['operator'] != '>'
        ):
            return None, 0

        return (
            float(r['threshold']),
            max(0, r['duration_s'])
        )

    offline = rules.get('r-ap-offline')

    offline_s = (
        max(1, offline['duration_s'])
        if offline and offline['enabled']
        else 3
    )

    recent = predicate(site, now - 300000, now)

    async def sustained(
        table, metric, groups, threshold, duration
    ):
        if threshold is None:
            return []

        grace_ms = (
            3000 if table == 'ap_ingestion'
            else max(1000, 3 * SAMPLE_MS)
        )

        start = now - duration * 1000
        where = predicate(site, start - grace_ms, now)
        group = ','.join(groups)

        rows = await query_influx(client, f"""
            SELECT
                {group},
                min({metric}) AS minimum,
                min(time) AS oldest,
                max(time) AS newest
            FROM {table}
            WHERE {where}
                AND {metric} IS NOT NULL
            GROUP BY {group}
        """)

        return [
            r for r in rows
            if r.get('minimum') is not None
            and float(r['minimum']) > threshold
            and epoch(r['oldest']) <= start + grace_ms
            and now - epoch(r['newest']) <= grace_ms
        ]

    util_limit, util_s = rule('r-ap-util', 60, 60)
    retry_limit, retry_s = rule('r-ap-retry', 10, 60)
    lag_limit, lag_s = rule('r-ap-lag', 500, 30)

    # Retrieve current telemetry from InfluxDB.
    try:
        latest, agents, util_bad, retry_bad, lag_bad = (
            await asyncio.gather(

                query_influx(client, radio_query(recent)),

                query_influx(client, f"""
                    SELECT
                        bssid,
                        max(time) AS seen,
                        max(
                            CASE WHEN heartbeat_ok
                            THEN time ELSE NULL END
                        ) AS last_heartbeat,
                        last_value(
                            heartbeat_ok ORDER BY time
                        ) AS heartbeat_ok,
                        last_value(
                            lag_ms_p95 ORDER BY time
                        ) AS lag
                    FROM ap_ingestion
                    WHERE {recent}
                    GROUP BY bssid
                """),

                sustained(
                    'ap_radio', 'util_busy_pct',
                    ('bssid',), util_limit, util_s
                ),

                sustained(
                    'ap_radio', 'tx_retry_pct',
                    ('bssid',), retry_limit, retry_s
                ),

                sustained(
                    'ap_ingestion', 'lag_ms_p95',
                    ('bssid',), lag_limit, lag_s
                )
            )
        )

    except Exception as exc:
        logger.exception('AP list telemetry query failed')

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'Telemetry query failed or is unavailable.'
        ) from exc

    radio_map = {
        r['bssid']: r for r in latest
    }

    agents = {
        r['bssid']: r for r in agents
    }

    # Determine connected stations.
    memberships = association_map(latest, now)

    station_counts = Counter(memberships.values())

    flow_counts = Counter(
        memberships[r['mac']]
        for r in managed
        if r['mac'] in memberships
    )

    # Determine performance degradation reasons.
    reasons = defaultdict(list)

    for bad, label in (
        (util_bad, 'utilisation'),
        (retry_bad, 'retry rate')
    ):
        for r in bad:
            reasons[r['bssid']].append(
                f'Sustained high {label}'
            )

    for r in lag_bad:
        reasons[r['bssid']].append(
            'Sustained telemetry lag'
        )

    rows = []

    for a in aps:

        bssid = a['bssid']
        agent = agents.get(bssid, {})
        sample = radio_map.get(bssid, {})

        sample_age = age(now, sample.get('time'))
        heartbeat_age = age(now, agent.get('seen'))

        fresh = (
            sample_age is not None
            and sample_age <= 3
        )

        known = (
            fresh
            and type(sample.get('oper_up')) is bool
        )

        active = known and sample['oper_up']

        _, health = assess_ap(
            agent.get('heartbeat_ok'),
            heartbeat_age,
            [sample_age],
            reasons[bssid],
            offline_s,
            oper_up=sample.get('oper_up')
        )

        clients = station_counts[bssid] if known else None
        flows = flow_counts[bssid] if known else None

        # Preserve the existing frontend response structure.
        data = [{
            'radio': bssid,
            'band': a['band'],
            'channel': a['channel'],
            'widthMhz': a['channel_width_mhz'],
            'clients': clients,

            'util': number(sample.get('util_busy_pct'))
                    if active else None,

            'dl': rate(sample.get('tx_bytes'))
                  if active else None,

            'ul': rate(sample.get('rx_bytes'))
                  if active else None,

            'retry': number(sample.get('tx_retry_pct'))
                     if active else None,

            'noise': number(sample.get('noise_dbm'))
                     if active else None,

            'flows': flows,
            'staleS': sample_age
        }]

        connected = (
            heartbeat_age is not None
            and heartbeat_age <= offline_s
            and agent.get('heartbeat_ok') is True
        )

        row = {
            'apId': bssid,
            'bssid': bssid,
            'name': bssid,
            'status': health,
            'floor': a['floor_name'],
            'model': a['model'],
            'mac': mac_view(bssid, permissions),
            'ip': a['ip'],
            'radios': data,
            'clients': clients,
            'flows': flows,
            'lastSeen': epoch(agent.get('last_heartbeat')),

            'agentState': (
                'connected' if connected
                else 'disconnected'
            )
        }

        if 'details.engineering' in permissions:
            row['telemetryLagMs'] = number(
                agent.get('lag')
            )

        rows.append(row)

    # Retrieve open alert counts.
    counts = {
        'critical': 0,
        'warning': 0,
        'info': 0
    }

    for r in await db.fetch("""
        SELECT severity, count(*) AS n
        FROM alert
        WHERE site_id = $1
            AND ended_at IS NULL
            AND status <> 'resolved'
        GROUP BY severity
    """, site):
        counts[r['severity']] = r['n']

    meta = {
        'user': session['user'],
        'permissions': permissions,
        'sites': [site_view(s) for s in sites],
        'site': site_view(chosen),
        'window': window,
        'generatedAt': now_ms(),
        'source': 'api',
        'openAlerts': counts,
        'refreshS': refresh_seconds(window, permissions)
    }

    return JSONResponse(
        content={
            'meta': meta,
            'data': {
                'rows': rows,
                'floors': sorted({
                    a['floor_name']
                    for a in aps
                    if a['floor_name']
                }),
                'bands': sorted({
                    a['band'] for a in aps
                })
            }
        },
        headers={'Cache-Control': 'no-store'}
    )