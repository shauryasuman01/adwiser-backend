"""Overview dashboard derived from BSSID and flow telemetry."""

import asyncio
import json
import logging
import math
import time

from datetime import datetime, timezone
from urllib.parse import quote

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from app.database.influx import query_influx
from app.middleware.auth import AuthError, require_user
from app.services.session import session_response
from app.services.ap_health import assess_ap


router = APIRouter(
    prefix='/api/v1/adwiser',
    tags=['Monitor']
)

logger = logging.getLogger(__name__)

STEPS = (
    1, 2, 5, 10, 15, 30, 60, 120,
    300, 600, 900, 1800, 3600,
    7200, 18000, 36000, 72000,
    180000, 360000
)


# ------------------------------------------------------
# Shared helper functions
# ------------------------------------------------------

def now_ms():
    return time.time_ns() // 1_000_000


def epoch(value):

    if value is None:
        return None

    if isinstance(value, (int, float)):
        return int(value)

    if isinstance(value, str):
        value = datetime.fromisoformat(
            value.replace('Z', '+00:00')
        )

    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)

    return int(value.timestamp() * 1000)


def number(value):

    if value is None:
        return None

    value = float(value)

    return value if math.isfinite(value) else None


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def predicate(site, start, end):

    def ts(ms):

        value = datetime.fromtimestamp(
            ms / 1000,
            timezone.utc
        ).isoformat().replace('+00:00', 'Z')

        return 'TIMESTAMP ' + literal(value)

    return (
        f"site_id = {literal(site)} "
        f"AND time >= {ts(start)} "
        f"AND time < {ts(end)}"
    )


def scope_window(params, permissions, now):

    spans = {
        'live': 300000,
        '15m': 900000,
        '1h': 3600000,
        '6h': 21600000,
        '24h': 86400000,
        '7d': 604800000
    }

    name = params.get('range', 'live')

    try:

        if name == 'custom':

            start = int(params['from'])
            end = int(params['to'])

            if (
                not 0 <= start < end
                or end > now
                or end-start > 400*86400000
            ):
                raise ValueError

        else:

            if 'from' in params or 'to' in params:
                raise ValueError

            start = now-spans[name]
            end = now

    except (KeyError, ValueError, OverflowError):

        raise AuthError(
            400, 'INVALID_REQUEST',
            'Invalid time range.'
        )

    span = end-start

    minimum = (
        1 if span <= 900000
        else 10 if span <= 21600000
        else 60 if span <= 604800000
        else 3600
    )

    if 'resolution.1s' not in permissions:
        minimum = max(minimum, 5)

    step = next(
        s for s in STEPS
        if s >= minimum
        and math.ceil(
            (end-(start//(s*1000))*(s*1000))
            / (s*1000)
        ) <= 600
    )

    return {
        'range': name,
        'from': start,
        'to': end,
        'bucketS': step,
        'tier': 'raw'
    }


def refresh_seconds(window, permissions):

    if window['range'] != 'live':
        return 86400

    return 1 if 'resolution.1s' in permissions else 5


def chart(rows, window, unit, fields):

    step = window['bucketS']*1000

    start = window['from']//step*step

    count = math.ceil(
        (window['to']-start)/step
    )

    series = [
        {
            'key': key,
            'label': label,
            'values': [None]*count
        }
        for key, label, column in fields
    ]

    for r in rows:

        timestamp = epoch(r.get('bucket'))

        if timestamp is None:
            continue

        i = (timestamp-start)//step

        if 0 <= i < count:

            for item, (_, _, column) in zip(
                series, fields
            ):
                item['values'][i] = number(
                    r.get(column)
                )

    return {
        'start': start,
        'stepMs': step,
        'unit': unit,
        'decimals': 1,
        'series': series
    }


def status(label, tone):

    return {
        'label': label,
        'tone': tone
    }


def kpi(
    suffix, label, value,
    context, tone='neutral', **extra
):

    return {
        'id': 'S1-W1'+suffix,
        'label': label,
        'value': str(value) if value is not None else '—',
        'context': context,
        'tone': tone,
        **extra
    }


def site_view(row):

    return {
        'siteId': row['site_id'],
        'name': row['name'],
        'timezone': row['timezone'],
        'slaTargetPct': number(row['sla_target_pct'])
    }


def alert_view(row):

    kind = row['entity_type']
    ident = row['entity_id']

    encoded = quote(ident or '', safe='')

    link = {
        'ap': f'/aps/{encoded}',
        'client': f'/clients?client={encoded}',
        'flow': f'/flows/{encoded}',
        'controller': '/scheduler'
    }.get(kind)

    return {
        'alertId': row['alert_id'],
        'title': row['title'],
        'severity': row['severity'],
        'source': row['source'],
        'entityType': kind,
        'entityId': ident,
        'entityName': row['entity_name'] or ident,
        'entityLink': link,
        'score': number(row['score']),
        'startedAt': epoch(row['started_at']),
        'endedAt': epoch(row['ended_at']),
        'status': row['status']
    }


# ------------------------------------------------------
# Retrieve flows closest to their SLA latency bounds
# ------------------------------------------------------

async def closest_flows(
    db, client, site, where,
    configs, ap_names, window
):

    eligible = {
        r['flow_id']: r
        for r in configs
        if r['lat_bound_ms']
        and r['lat_bound_ms'] > 0
    }

    if not eligible:
        return []

    ids = ','.join(
        literal(i) for i in eligible
    )

    rows = await query_influx(client, f'''
        SELECT
            flow_id,

            last_value(
                bssid ORDER BY time
            ) AS bssid,

            last_value(
                lat_p50_ms ORDER BY time
            ) AS p50,

            last_value(
                lat_p95_ms ORDER BY time
            ) AS p95,

            last_value(
                lat_p99_ms ORDER BY time
            ) AS p99,

            last_value(
                jitter_ms ORDER BY time
            ) AS jitter,

            last_value(
                thpt_mbps ORDER BY time
            ) AS thpt,

            last_value(
                sla_state ORDER BY time
            ) AS sla_state,

            sum(pkts) AS offered,
            sum(lost_pkts) AS lost,
            sum(deadline_miss) AS misses,

            avg(
                CASE
                    WHEN sla_state=2 THEN 0.0
                    WHEN sla_state IN (0,1) THEN 100.0
                    ELSE NULL
                END
            ) AS compliance

        FROM flow_kpi

        WHERE {where}
            AND flow_id IN ({ids})

        GROUP BY flow_id
    ''')

    out = []

    for r in rows:

        cfg = eligible[r['flow_id']]

        bound = number(cfg['lat_bound_ms'])
        p95 = number(r.get('p95'))

        if p95 is None:
            continue

        bssid = r.get('bssid')

        offered = number(r.get('offered'))
        lost = number(r.get('lost'))

        label, tone = {
            0: ('In SLA', 'good'),
            1: ('At risk', 'warn'),
            2: ('Violating', 'crit')
        }.get(
            r.get('sla_state'),
            ('Unknown', 'neutral')
        )

        out.append({
            'flowId': r['flow_id'],
            'name': cfg['name'],
            'status': status(label, tone),
            'slaClass': cfg['sla_name'],

            'client': (
                cfg['hostname']
                or cfg['label']
                or cfg['mac']
            ),

            'staId': cfg['mac'],

            'ap': ap_names.get(bssid, bssid),
            'apId': bssid,

            'direction': cfg['direction'],

            'p50': number(r.get('p50')),
            'p95': p95,
            'p99': number(r.get('p99')),

            'bound': bound,
            'jitter': number(r.get('jitter')),
            'thpt': number(r.get('thpt')),
            'minThpt': number(cfg['min_thpt_mbps']),

            'lossPct': (
                100*lost/offered
                if offered and lost is not None
                else None
            ),

            'deadlineMiss': number(r.get('misses')),
            'compliance': number(r.get('compliance')),

            'margin': p95/bound,
            'spark': []
        })

    out.sort(
        key=lambda r: r['margin'],
        reverse=True
    )

    out = out[:5]

    if out:

        ids = ','.join(
            literal(r['flowId'])
            for r in out
        )

        step = max(
            window['bucketS'],
            math.ceil(
                (window['to']-window['from'])
                / 40000
            )
        )

        samples = await query_influx(client, f'''
            SELECT
                flow_id,

                date_bin(
                    INTERVAL '{step} seconds',
                    time
                ) AS bucket,

                avg(lat_p95_ms) AS p95

            FROM flow_kpi

            WHERE {where}
                AND flow_id IN ({ids})

            GROUP BY flow_id, bucket

            ORDER BY bucket
        ''')

        for r in out:

            r['spark'] = [
                number(s.get('p95'))
                for s in samples
                if s.get('flow_id') == r['flowId']
            ][-40:]

    return out


# ------------------------------------------------------
# Main Overview API
# ------------------------------------------------------

@router.get('/overview')
async def overview(
    request: Request,
    user=Depends(require_user)
):

    # Local imports prevent circular imports because
    # aps.py and monitor.py import helpers from this file.
    from app.routes.aps import (
        radio_query,
        association_map
    )

    db = request.app.state.pg_pool
    client = request.app.state.influx_client

    session = await session_response(db, user)

    permissions = session['permissions']
    full_mac = 'mac.full' in permissions

    now = now_ms()

    window = scope_window(
        request.query_params,
        permissions,
        now
    )

    # --------------------------------------------------
    # 1. Retrieve site configuration
    # --------------------------------------------------

    sites = await db.fetch('''
        SELECT
            site_id,
            name,
            timezone,
            sla_target_pct
        FROM site
        ORDER BY name, site_id
    ''')

    requested = request.query_params.get('site')

    chosen = (
        next(
            (
                s for s in sites
                if s['site_id'] == requested
            ),
            None
        )
        if requested is not None
        else (sites[0] if sites else None)
    )

    if chosen is None:

        raise AuthError(
            400 if sites else 503,

            'INVALID_REQUEST'
            if sites else 'INTERNAL_ERROR',

            'Unknown site.'
            if sites else 'No sites configured.'
        )

    site = chosen['site_id']

    step = window['bucketS']

    where = predicate(
        site, window['from'], window['to']
    )

    recent = predicate(
        site, now-300000, now
    )

    # --------------------------------------------------
    # 2. Retrieve AP and floor inventory
    # --------------------------------------------------

    aps = await db.fetch('''
        SELECT
            bssid::text AS bssid,
            floor_id,
            x_m,
            y_m

        FROM ap

        WHERE site_id=$1
            AND retired_at IS NULL

        ORDER BY bssid
    ''', site)

    floors = await db.fetch('''
        SELECT *
        FROM floor
        WHERE site_id=$1
        ORDER BY name
    ''', site)

    # --------------------------------------------------
    # 3. Retrieve managed flows
    # --------------------------------------------------

    configs = await db.fetch('''
        SELECT

            f.flow_id,
            f.name,
            f.mac::text AS mac,
            f.direction,

            c.hostname,
            c.label,

            s.name AS sla_name,
            s.lat_bound_ms,
            s.min_thpt_mbps

        FROM flow f

        JOIN client c
            ON c.site_id=f.site_id
            AND c.mac=f.mac

        LEFT JOIN sla_class s
            ON s.sla_class_id=f.sla_class_id

        WHERE f.site_id=$1
            AND f.retired_at IS NULL
            AND f.managed IS TRUE

    ''', site)

    ap_names = {
        a['bssid']: a['bssid']
        for a in aps
    }

    threshold = await db.fetchval('''
        SELECT threshold
        FROM alert_rule
        WHERE rule_id='r-ap-util'
            AND enabled IS TRUE
    ''')

    util_warn = (
        number(threshold)
        if threshold is not None
        else 60.0
    )

    # --------------------------------------------------
    # 4. Retrieve active alert counts
    # --------------------------------------------------

    counts = {
        'critical': 0,
        'warning': 0,
        'info': 0
    }

    for r in await db.fetch('''
        SELECT severity, count(*) AS n

        FROM alert

        WHERE site_id=$1
            AND ended_at IS NULL
            AND status<>'resolved'

        GROUP BY severity
    ''', site):

        counts[r['severity']] = r['n']

    alerts = []

    if full_mac:

        alerts = await db.fetch('''
            SELECT
                a.*,

                COALESCE(
                    p.bssid::text,
                    c.hostname,
                    c.label,
                    f.name
                ) AS entity_name

            FROM alert a

            LEFT JOIN ap p
                ON a.entity_type='ap'
                AND p.site_id=a.site_id
                AND p.bssid::text=a.entity_id

            LEFT JOIN client c
                ON a.entity_type='client'
                AND c.site_id=a.site_id
                AND c.mac::text=a.entity_id

            LEFT JOIN flow f
                ON a.entity_type='flow'
                AND f.site_id=a.site_id
                AND f.flow_id=a.entity_id

            WHERE a.site_id=$1
                AND a.ended_at IS NULL
                AND a.status<>'resolved'

            ORDER BY a.started_at DESC

            LIMIT 5
        ''', site)

    # --------------------------------------------------
    # 5. Derive site performance from flow telemetry
    # --------------------------------------------------

    managed_ids = ','.join(
        literal(r['flow_id'])
        for r in configs
    )

    historical_sql = f'''
        WITH samples AS (

            SELECT
                time,

                max(lat_p95_ms) AS worst,

                approx_percentile_cont(
                    lat_p95_ms, 0.5
                ) AS median,

                first_value(
                    flow_id
                    ORDER BY lat_p95_ms DESC NULLS LAST
                ) AS worst_id,

                sum(
                    CASE
                        WHEN flow_id LIKE '%-downlink'
                        THEN thpt_mbps
                        ELSE NULL
                    END
                ) AS dl,

                sum(
                    CASE
                        WHEN flow_id LIKE '%-uplink'
                        THEN thpt_mbps
                        ELSE NULL
                    END
                ) AS ul,

                sum(
                    CASE
                        WHEN sla_state=2 THEN 1
                        ELSE 0
                    END
                ) AS violations,

                sum(
                    CASE
                        WHEN sla_state IN (0,1,2) THEN 1
                        ELSE 0
                    END
                ) AS observations

            FROM flow_kpi

            WHERE {where}
                AND flow_id IN ({managed_ids})

            GROUP BY time
        )

        SELECT

            date_bin(
                INTERVAL '{step} seconds',
                time
            ) AS bucket,

            max(worst) AS worst,
            avg(median) AS median,

            first_value(
                worst_id
                ORDER BY worst DESC NULLS LAST
            ) AS worst_id,

            avg(dl) AS dl,
            avg(ul) AS ul,

            max(violations) AS violating,

            sum(violations) AS violations,
            sum(observations) AS observations

        FROM samples

        GROUP BY bucket

        ORDER BY bucket
    '''

    current_sql = f'''
        SELECT
            flow_id,
            bssid,

            max(time) AS seen,

            last_value(
                sla_state ORDER BY time
            ) AS sla_state

        FROM flow_kpi

        WHERE {predicate(site, now-10000, now)}
            AND flow_id IN ({managed_ids})

        GROUP BY flow_id, bssid
    '''

    async def empty():
        return []

    # --------------------------------------------------
    # 6. Query telemetry concurrently
    # --------------------------------------------------

    try:

        rows, radio, agents, hosts, schedules, current = (
            await asyncio.gather(

                query_influx(client, historical_sql)
                if configs else empty(),

                query_influx(
                    client,
                    radio_query(recent)
                ),

                query_influx(client, f'''
                    SELECT
                        bssid,

                        last_value(
                            heartbeat_ok ORDER BY time
                        ) AS heartbeat_ok,

                        max(time) AS seen

                    FROM ap_ingestion

                    WHERE {recent}

                    GROUP BY bssid
                '''),

                query_influx(client, f'''
                    SELECT max(time) AS seen
                    FROM ctrl_host
                    WHERE {recent}
                '''),

                query_influx(client, f'''
                    SELECT time, schedule_ver

                    FROM sched_stats

                    WHERE {recent}

                    ORDER BY time DESC

                    LIMIT 1
                '''),

                query_influx(client, current_sql)
                if configs else empty()
            )
        )

        closest = (
            await closest_flows(
                db, client, site, where,
                configs, ap_names, window
            )
            if full_mac else []
        )

    except Exception as exc:

        logger.exception(
            'Overview telemetry query failed'
        )

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'Telemetry query failed or is unavailable.'
        ) from exc

    # --------------------------------------------------
    # 7. Determine current station associations
    # --------------------------------------------------

    memberships = association_map(radio, now)

    radio_map = {
        r['bssid']: r for r in radio
    }

    by_agent = {
        r['bssid']: r for r in agents
    }

    per_ap = []
    offline = []
    unknown = []

    online = 0
    reporting = set()

    for a in aps:

        bssid = a['bssid']

        agent = by_agent.get(bssid, {})
        sample = radio_map.get(bssid, {})

        sample_time = epoch(sample.get('time'))
        agent_time = epoch(agent.get('seen'))

        sample_age = (
            (now-sample_time)/1000
            if sample_time is not None
            else None
        )

        heartbeat_age = (
            (now-agent_time)/1000
            if agent_time is not None
            else None
        )

        fresh = (
            sample_age is not None
            and 0 <= sample_age <= 3
        )

        valid_snapshot = False

        if fresh:

            try:

                macs = json.loads(
                    sample['associated_macs_json']
                )

                valid_snapshot = (
                    type(sample.get('oper_up')) is bool
                    and isinstance(macs, list)
                    and all(
                        isinstance(m, str)
                        for m in macs
                    )
                    and len(set(macs)) == len(macs)
                    and len(macs) == sample.get('n_clients')
                    and (sample['oper_up'] or not macs)
                )

            except (KeyError, TypeError, ValueError):
                pass

        if valid_snapshot:
            reporting.add(bssid)

        util = (
            number(sample.get('util_busy_pct'))
            if fresh and sample.get('oper_up') is True
            else None
        )

        reasons = []

        if util is not None and util > util_warn:
            reasons.append('High airtime utilisation')

        is_online, state = assess_ap(
            agent.get('heartbeat_ok'),
            heartbeat_age,
            [sample_age],
            reasons,
            oper_up=sample.get('oper_up')
        )

        if is_online:
            online += 1

        elif state['label'] == 'Offline':
            offline.append(bssid)

        else:
            unknown.append(bssid)

        client_count = sum(
            associated == bssid
            for associated in memberships.values()
        )

        per_ap.append({
            'apId': bssid,
            'bssid': bssid,
            'name': bssid,

            'floorId': a['floor_id'],
            'xM': number(a['x_m']),
            'yM': number(a['y_m']),

            'clients': (
                client_count
                if valid_snapshot
                else None
            ),

            'status': state,
            'util': util
        })

    # Count unique associated station MACs.
    clients = len(memberships)

    known_bssids = set(ap_names)

    complete = (
        bool(known_bssids)
        and known_bssids <= reporting
        and set(memberships.values()) <= known_bssids
    )

    # --------------------------------------------------
    # 8. Determine current managed flow states
    # --------------------------------------------------

    current_by_flow = {
        (r['flow_id'], r['bssid']): r
        for r in current
    }

    flow_states = {
        0: 0,
        1: 0,
        2: 0,
        'unknown': 0
    }

    for f in configs:

        bssid = memberships.get(f['mac'])

        sample = current_by_flow.get(
            (f['flow_id'], bssid),
            {}
        )

        seen = epoch(sample.get('seen'))

        if (
            bssid is not None
            and seen is not None
            and 0 <= now-seen <= 3000
            and sample.get('sla_state') in (0,1,2)
        ):

            flow_states[sample['sla_state']] += 1

        else:

            flow_states['unknown'] += 1

    # --------------------------------------------------
    # 9. Calculate historical SLA compliance
    # --------------------------------------------------

    observations = sum(
        r.get('observations') or 0
        for r in rows
    )

    violations = sum(
        r.get('violations') or 0
        for r in rows
    )

    compliance = (
        100*(observations-violations)/observations
        if observations else None
    )

    target = number(chosen['sla_target_pct'])

    # --------------------------------------------------
    # 10. Determine controller availability
    # --------------------------------------------------

    host_seen = (
        epoch(hosts[0].get('seen'))
        if hosts else None
    )

    controller = (
        'Unknown'
        if host_seen is None
        else 'Stale'
        if not 0 <= now-host_seen <= 30000
        else 'Healthy'
    )

    schedule = (
        schedules[0].get('schedule_ver')
        if schedules else None
    )

    ap_context = []

    if offline:
        ap_context.append(f'{len(offline)} offline')

    if unknown:
        ap_context.append(f'{len(unknown)} unknown/stale')

    # --------------------------------------------------
    # 11. Construct KPI cards
    # --------------------------------------------------

    kpis = [

        kpi(
            'a',
            'APs online',
            f'{online} / {len(aps)}',

            '; '.join(ap_context)
            or (
                'All registered APs online'
                if aps else 'No registered APs'
            ),

            'warn'
            if offline or unknown
            else 'good' if aps
            else 'neutral',

            link='/aps?status=offline'
        ),

        kpi(
            'b',
            'Clients',

            clients if complete else None,

            'Currently associated'
            if complete
            else (
                f'{clients} observed; '
                'association coverage incomplete'
            )
        ),

        kpi(
            'c',
            'Managed flows',
            len(configs),

            (
                f"{flow_states[0]} in SLA, "
                f"{flow_states[1]} at risk, "
                f"{flow_states[2]} violating, "
                f"{flow_states['unknown']} unknown"
            ),

            'crit' if flow_states[2]
            else 'warn' if flow_states[1]
            else 'neutral' if flow_states['unknown']
            or not configs
            else 'good'
        ),

        kpi(
            'd',
            'SLA compliance',

            (
                f'{compliance:.1f}%'
                if compliance is not None
                else None
            ),

            f'Target ≥ {target:g}%'
            if target is not None
            else 'No target',

            'neutral'
            if compliance is None or target is None
            else 'good' if compliance >= target
            else 'warn',

            unit='%'
        ),

        kpi(
            'e',
            'Open alerts',
            sum(counts.values()),

            (
                f"{counts['critical']} critical, "
                f"{counts['warning']} warning"
            ),

            'crit' if counts['critical']
            else 'warn' if counts['warning']
            else 'good'
        ),

        kpi(
            'f',
            'Controller',
            controller,

            f'Schedule v{schedule}'
            if schedule is not None
            else 'Schedule unavailable',

            'good' if controller == 'Healthy'
            else 'warn' if controller == 'Stale'
            else 'neutral',

            eng=True,

            **(
                {'link': '/scheduler'}
                if 'scheduler.view' in permissions
                else {}
            )
        )
    ]

    # --------------------------------------------------
    # 12. Construct latency and throughput charts
    # --------------------------------------------------

    latency = chart(
        rows,
        window,
        'ms',
        [
            ('worst', 'Worst flow p95', 'worst'),
            ('median', 'Median flow p95', 'median')
        ]
    )

    throughput = chart(
        rows,
        window,
        'Mbps',
        [
            ('dl', 'Downlink', 'dl'),
            ('ul', 'Uplink', 'ul')
        ]
    )

    bounds = [
        float(r['lat_bound_ms'])
        for r in configs
        if r['lat_bound_ms'] is not None
    ]

    latency['refs'] = (
        [{
            'label': 'Tightest SLA bound',
            'value': min(bounds)
        }]
        if bounds else []
    )

    latency['notes'] = [
        None
    ]*len(latency['series'][0]['values'])

    latency['bands'] = []

    flow_names = {
        r['flow_id']: r['name']
        for r in configs
    }

    for r in rows:

        t = epoch(r['bucket'])

        i = (
            (t-latency['start'])
            // latency['stepMs']
        )

        if not 0 <= i < len(latency['notes']):
            continue

        if full_mac:

            name = flow_names.get(
                r.get('worst_id')
            )

            if name:
                latency['notes'][i] = 'Worst: '+name

        if (r.get('violating') or 0) > 0:

            latency['bands'].append({
                'from': max(t, window['from']),
                'to': min(
                    t+latency['stepMs'],
                    window['to']
                )
            })

    # --------------------------------------------------
    # 13. Construct floor maps
    # --------------------------------------------------

    floor_data = []

    for f in floors:

        rooms = f['rooms']

        if isinstance(rooms, str):
            rooms = json.loads(rooms)

        floor_data.append({

            'floorId': f['floor_id'],
            'name': f['name'],

            'widthM': number(f['width_m']),
            'heightM': number(f['height_m']),

            'rooms': rooms,

            'planImageUrl': f['plan_image_url'],

            'aps': [

                {
                    k: v
                    for k, v in a.items()
                    if k != 'floorId'
                }

                for a in per_ap

                if a['floorId'] == f['floor_id']
                and a['xM'] is not None
                and a['yM'] is not None
            ]
        })

    # --------------------------------------------------
    # 14. Construct API response
    # --------------------------------------------------

    data = {

        'kpis': kpis,

        'floors': floor_data,

        'latency': latency,

        'throughput': throughput,

        'utilByAp': [

            {
                'label': a['name'],
                'value': a['util'],

                'tone': (
                    'neutral'
                    if a['util'] is None
                    else 'warn'
                    if a['util'] > util_warn
                    else 'good'
                ),

                'link': '/aps/'+quote(
                    a['apId'],
                    safe=''
                )
            }

            for a in per_ap
        ],

        'utilWarn': util_warn,

        'closest': closest,

        'recentAlerts': [
            alert_view(a) for a in alerts
        ],

        'associationCoverage': {
            'knownBssids': len(known_bssids),
            'reportingBssids': len(reporting),
            'observedClients': clients,
            'complete': complete
        }
    }

    meta = {

        'user': session['user'],

        'permissions': permissions,

        'sites': [
            site_view(s)
            for s in sites
        ],

        'site': site_view(chosen),

        'window': window,

        'generatedAt': now_ms(),

        'source': 'api',

        'openAlerts': counts,

        'refreshS': refresh_seconds(
            window, permissions
        )
    }

    return JSONResponse(

        content={
            'meta': meta,
            'data': data
        },

        headers={
            'Cache-Control': 'no-store'
        }
    )