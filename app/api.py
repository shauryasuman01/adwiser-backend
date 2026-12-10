# === services/ap_health ===
"""Operational state for one independently monitored BSSID."""


def assess_ap(
    heartbeat_ok,
    heartbeat_age_s,
    radio_ages_s,
    reasons=(),
    freshness_s=3,
    *,
    oper_up=None
):
    heartbeat_fresh = (
        heartbeat_age_s is not None
        and 0 <= heartbeat_age_s <= freshness_s
    )

    radio_fresh = bool(radio_ages_s) and all(
        age is not None and 0 <= age <= freshness_s
        for age in radio_ages_s
    )

    # Explicitly disabled BSSID.
    if radio_fresh and oper_up is False:
        return False, {
            'label': 'Offline',
            'tone': 'crit'
        }

    # Agent communication is unavailable.
    if not heartbeat_fresh or heartbeat_ok is not True:
        return False, {
            'label': 'Unknown',
            'tone': 'neutral'
        }

    # Agent is communicating, but wireless state is unavailable.
    if not radio_fresh or oper_up is not True:
        return False, {
            'label': 'Stale',
            'tone': 'neutral'
        }

    # Operational BSSID with performance problems.
    if reasons:
        return True, {
            'label': 'Degraded',
            'tone': 'warn',
            'reason': '; '.join(reasons)
        }

    return True, {
        'label': 'Healthy',
        'tone': 'good'
    }


# === routes/overview ===
"""Overview dashboard derived from BSSID and flow telemetry."""

import asyncio
import json
import logging
import math
import time

from datetime import datetime, timezone, timedelta
from collections import OrderedDict
from urllib.parse import quote

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from app.db import query_influx
from app.auth import AuthError, require_user
from app.auth import session_response
pass


overview_router = APIRouter(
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

    if start < now - 7*86400000:
        raise AuthError(
            400, 'INVALID_REQUEST',
            'Historical data is available for up to 7 days.'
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



# Historical Overview aggregation: bound the expensive per-sample
# GROUP BY time. Cache only completed, older chunks for a short time.
# The lock also coalesces identical concurrent chunk reads without
# launching detached tasks or holding the lock across an entire range.
_OVERVIEW_CHUNK_MS = 300000
_OVERVIEW_CACHE_TTL_S = 30
_OVERVIEW_CACHE_MAX = 256
_OVERVIEW_QUERY_LOCK = asyncio.Lock()
_OVERVIEW_CACHE = OrderedDict()


async def _overview_chunk(client, sql, site, start, end, base):
    from app.db import InfluxQueryError

    async def read(lower, upper, depth=0):
        try:
            return await query_influx(
                client, sql.replace(base, predicate(site, lower, upper), 1)
            )
        except InfluxQueryError as exc:
            # A memory/file-budget failure may succeed over a smaller
            # interval. Do not retry authentication or syntax failures.
            if (
                not (exc.file_limit or (
                    exc.status == 429
                    and 'resources exhausted' in str(exc).lower()
                ))
                or depth >= 5
                or upper - lower <= 10000
            ):
                raise

            middle = lower + (upper-lower)//2
            return (
                await read(lower, middle, depth+1)
                + await read(middle, upper, depth+1)
            )

    complete = (
        start % _OVERVIEW_CHUNK_MS == 0
        and end-start == _OVERVIEW_CHUNK_MS
        and end <= now_ms()-30000
    )
    chunk_sql = sql.replace(base, predicate(site, start, end), 1)
    key = (client, chunk_sql)

    async with _OVERVIEW_QUERY_LOCK:
        clock = time.monotonic()
        while _OVERVIEW_CACHE:
            first_key = next(iter(_OVERVIEW_CACHE))
            if _OVERVIEW_CACHE[first_key][0] > clock:
                break
            _OVERVIEW_CACHE.popitem(last=False)

        cached = _OVERVIEW_CACHE.get(key) if complete else None
        if cached is not None and cached[0] > clock:
            return cached[1]

        rows = await read(start, end)

        if complete:
            _OVERVIEW_CACHE[key] = (
                time.monotonic()+_OVERVIEW_CACHE_TTL_S, rows
            )
            _OVERVIEW_CACHE.move_to_end(key)
            while len(_OVERVIEW_CACHE) > _OVERVIEW_CACHE_MAX:
                _OVERVIEW_CACHE.popitem(last=False)

        return rows


def _merge_overview_rows(merged, rows):
    """Merge disjoint per-timestamp aggregate states into chart buckets."""
    for row in rows:
        bucket = epoch(row['bucket'])
        if bucket is None:
            raise RuntimeError('Missing Overview chart bucket')

        state = merged.setdefault(bucket, {
            'bucket': row['bucket'],
            'worst': None, 'worst_id': None,
            'violating': None, 'violations': 0, 'observations': 0,
            '_sums': {'median': 0.0, 'dl': 0.0, 'ul': 0.0},
            '_counts': {'median': 0, 'dl': 0, 'ul': 0}
        })
        worst = row.get('worst')
        if worst is not None and (
            state['worst'] is None or worst > state['worst']
        ):
            state['worst'] = worst
            state['worst_id'] = row.get('worst_id')
        elif state['worst'] is None and state['worst_id'] is None:
            state['worst_id'] = row.get('worst_id')

        violating = row.get('violating')
        if violating is not None:
            state['violating'] = (
                violating if state['violating'] is None
                else max(state['violating'], violating)
            )

        for name in ('violations', 'observations'):
            state[name] += row.get(name) or 0

        for name in ('median', 'dl', 'ul'):
            n = int(row['_n_'+name])
            value = row.get(name)
            if n and value is not None:
                state['_sums'][name] += float(value)*n
                state['_counts'][name] += n


async def bounded_overview_history(client, sql, site, start, end):
    base = predicate(site, start, end)
    if sql.count(base) != 1:
        raise ValueError('Overview query requires one canonical time filter')

    merged = {}
    lower = start

    # Seven days require at most 2017 fixed five-minute chunks.
    for _ in range(2018):
        if lower >= end:
            break
        upper = min(
            end, (lower//_OVERVIEW_CHUNK_MS+1)*_OVERVIEW_CHUNK_MS
        )
        rows = await _overview_chunk(client, sql, site, lower, upper, base)
        _merge_overview_rows(merged, rows)
        lower = upper

    if lower != end:
        raise RuntimeError('Overview history window budget exceeded')

    result = []
    for bucket in sorted(merged):
        state = merged[bucket]
        sums = state.pop('_sums')
        counts = state.pop('_counts')
        for name in ('median', 'dl', 'ul'):
            state[name] = sums[name]/counts[name] if counts[name] else None
        result.append(state)
    return result


async def bounded_monitor_query(
    client, sql, site, start, end, keys, modes,
    span=timedelta(hours=1)
):
    """Merge explicitly declared aggregate states across disjoint windows.

    SQL must contain exactly one canonical predicate(site, start, end).
    Each 'avg' output must also select count(expression) AS _n_<alias>.
    All outputs must be grouping keys or explicitly declared metrics.
    This intentionally does not rewrite arbitrary SQL or merge percentiles.
    """
    from app.db import query_influx_windows, influx_time_filter

    base = predicate(site, start, end)

    if sql.count(base) != 1:
        raise ValueError('Monitoring query requires one canonical time filter')

    if end <= start:
        return []

    def build_sql(lower, upper):
        where = (
            f"site_id = {literal(site)} "
            f"AND {influx_time_filter(lower, upper)}"
        )
        return sql.replace(base, where, 1).strip() + ' LIMIT 20001'

    merged = {}

    async for rows, _, _ in query_influx_windows(
        client,
        datetime.fromtimestamp(start / 1000, timezone.utc),
        datetime.fromtimestamp(end / 1000, timezone.utc),
        build_sql,
        span=span,
        max_rows=20000
    ):
        for row in rows:
            identity = tuple(
                epoch(row[k]) if k == 'bucket' else row[k]
                for k in keys
            )

            if identity not in merged:
                if len(merged) >= 120000:
                    raise RuntimeError('Monitoring result group budget exceeded')
                merged[identity] = {
                    'row': {k: row[k] for k in keys},
                    'values': {}
                }

            state = merged[identity]['values']

            for alias, mode in modes.items():
                value = row.get(alias)
                previous = state.get(alias)

                if mode == 'last':
                    # Groups in later disjoint intervals are newer.
                    state[alias] = value
                elif mode == 'avg':
                    n = int(row['_n_' + alias])
                    if n and value is not None:
                        old_sum, old_n = previous or (0.0, 0)
                        state[alias] = (old_sum + float(value)*n, old_n+n)
                elif value is not None:
                    if previous is None:
                        state[alias] = value
                    elif mode == 'sum':
                        state[alias] = previous + value
                    elif mode == 'max':
                        state[alias] = max(previous, value)
                    elif mode == 'min':
                        state[alias] = min(previous, value)
                    else:
                        raise ValueError('Unsupported monitoring aggregate')

    result = []

    for identity in sorted(
        merged,
        key=lambda k: tuple(
            (0, v) if isinstance(v, (int, float))
            else (1, str(v)) for v in k
        )
    ):
        item = merged[identity]
        row = item['row']

        for alias, mode in modes.items():
            value = item['values'].get(alias)
            if mode == 'avg' and value is not None:
                value = value[0] / value[1] if value[1] else None
            row[alias] = value

        result.append(row)

    return result


def histogram_distribution(rows, maximum_latency=None):
    """Cumulative distribution of packets covered by finite histogram bounds.

    Offered minus lost is admission success, not the number of departures.
    The largest finite cumulative bucket is the known covered population.
    Do not extrapolate an unknown tail or interpolate within a bucket.
    """
    hist = []

    try:
        for row in rows:
            bound = float(row['le_ms'])
            count = row['n']
            samples = int(row['samples'])

            if (
                not math.isfinite(bound)
                or bound < 0
                or count is None
                or int(count) != count
                or count < 0
                or samples <= 0
            ):
                raise ValueError('Invalid histogram row')

            hist.append((bound, int(count), samples))

        hist.sort()

        if (
            len({h[0] for h in hist}) != len(hist)
            or len({h[2] for h in hist}) > 1
            or any(a[1] > b[1] for a, b in zip(hist, hist[1:]))
        ):
            raise ValueError('Inconsistent cumulative histogram')

    except (KeyError, ValueError, TypeError, OverflowError):
        hist = []

    total = hist[-1][1] if hist else 0
    bounds = [h[0] for h in hist]
    cum = [100*h[1]/total for h in hist] if total else []

    estimates = {}

    for name, pct in (('p50', 50), ('p95', 95), ('p99', 99)):
        rank = (total*pct + 99)//100
        estimates[name] = (
            next(h[0] for h in hist if h[1] >= rank)
            if total else None
        )

    return {
        'le': bounds,
        'cum': cum,
        **estimates,
        'coveredPackets': total if hist else None,
        'highestBoundMs': bounds[-1] if bounds else None,
        'population': 'finite-histogram-covered-packets',
        'method': 'bucket-upper-bound',
        'tailBeyondHighestBound': (
            maximum_latency > bounds[-1]
            if maximum_latency is not None and bounds else None
        )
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
                cfg['mac']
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

@overview_router.get('/overview')
async def overview(
    request: Request,
    user=Depends(require_user)
):

    # Local imports prevent circular imports because
    # aps.py and monitor.py import helpers from this file.
    pass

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
            a.bssid::text AS bssid,
            a.base_mac::text AS base_mac,
            p.floor_id,
            p.x_m,
            p.y_m

        FROM ap a
        LEFT JOIN physical_ap p
          ON p.base_mac = a.base_mac
          AND p.site_id = a.site_id

        WHERE a.site_id=$1
            AND a.retired_at IS NULL

        ORDER BY a.bssid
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
        literal(flow_id)
        for flow_id in sorted(r['flow_id'] for r in configs)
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
            count(median) AS _n_median,

            first_value(
                worst_id
                ORDER BY worst DESC NULLS LAST
            ) AS worst_id,

            avg(dl) AS dl,
            avg(ul) AS ul,
            count(dl) AS _n_dl,
            count(ul) AS _n_ul,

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

                bounded_overview_history(
                    client, historical_sql, site,
                    window['from'], window['to']
                ) if configs else empty(),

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

            'baseMac': a['base_mac'],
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


    # Count physical APs independently of BSSIDs.
    physical_inventory = await db.fetch("""
        SELECT base_mac::text AS base_mac
        FROM physical_ap
        WHERE site_id = $1
    """, site)

    groups = {
        row['base_mac']: []
        for row in physical_inventory
    }

    unmapped = 0

    for a in per_ap:
        base_mac = a.get('baseMac')

        if base_mac in groups:
            groups[base_mac].append(
                a['status']['label']
            )
        else:
            unmapped += 1

    physical_online = 0
    physical_offline = 0
    physical_unknown = 0
    physical_degraded = 0

    for states in groups.values():
        if any(
            state in ('Healthy', 'Degraded')
            for state in states
        ):
            physical_online += 1

            if not all(
                state == 'Healthy'
                for state in states
            ):
                physical_degraded += 1

        elif states and all(
            state == 'Offline'
            for state in states
        ):
            physical_offline += 1

        else:
            physical_unknown += 1

    physical_total = len(groups)

    ap_context = [
        f'{online}/{len(aps)} Radios online'
    ]

    if physical_offline:
        ap_context.append(
            f'{physical_offline} APs offline'
        )

    if physical_degraded:
        ap_context.append(
            f'{physical_degraded} APs degraded'
        )

    if physical_unknown:
        ap_context.append(
            f'{physical_unknown} APs unknown/stale'
        )

    if unmapped:
        ap_context.append(
            f'{unmapped} unmapped BSSIDs'
        )

    kpis = [

        kpi(
            'a',
            'Physical APs online',
            f'{physical_online} / {physical_total}',

            '; '.join(ap_context),

            'warn'
            if (
                physical_offline
                or physical_unknown
                or physical_degraded
                or unmapped
            )
            else 'good' if physical_total
            else 'neutral',

            link='/aps'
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


    # Physical AP markers, independent of BSSID count.
    physical_groups = {}

    for a in per_ap:
        if not a.get('baseMac'):
            continue

        physical_groups.setdefault(
            a['baseMac'], []
        ).append(a)

    physical_markers = []

    tone_rank = {
        'good': 0,
        'neutral': 1,
        'warn': 2,
        'crit': 3
    }

    for base_mac, members in physical_groups.items():

        first = members[0]

        worst = max(
            members,
            key=lambda a: tone_rank.get(
                a['status']['tone'], 1
            )
        )

        utils = [
            a['util'] for a in members
            if a['util'] is not None
        ]

        marker = dict(first)

        marker.update({
            'baseMac': base_mac,
            'name': base_mac,
            'bssids': [a['bssid'] for a in members],
            'clients': sum(
                a['clients'] or 0 for a in members
            ),
            'util': max(utils) if utils else None,
            'status': dict(worst['status'])
        })

        physical_markers.append(marker)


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

                for a in physical_markers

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


# === services/monitor ===
"""Request-scoped Monitor metadata and JSON write validation."""
import json
from fastapi.responses import JSONResponse
from app.auth import AuthError
pass
from app.auth import session_response


async def scope(request, user):
    db = request.app.state.pg_pool
    session = await session_response(db, user)
    permissions = session['permissions']
    window = scope_window(request.query_params, permissions, now_ms())
    sites = await db.fetch('SELECT site_id,name,timezone,sla_target_pct FROM site ORDER BY name,site_id')
    selected = request.query_params.get('site')
    site = next((s for s in sites if s['site_id'] == selected), None) if selected is not None else (sites[0] if sites else None)
    if site is None:
        raise AuthError(400 if sites else 503, 'INVALID_REQUEST' if sites else 'INTERNAL_ERROR', 'Unknown site.' if sites else 'No sites configured.')
    counts = {'critical': 0, 'warning': 0, 'info': 0}
    for row in await db.fetch("SELECT severity,count(*) AS n FROM alert WHERE site_id=$1 AND ended_at IS NULL AND status<>'resolved' GROUP BY severity", site['site_id']):
        counts[row['severity']] = row['n']
    meta = {'user': session['user'], 'permissions': permissions, 'sites': [site_view(s) for s in sites],
            'site': site_view(site), 'window': window, 'generatedAt': now_ms(), 'source': 'api',
            'openAlerts': counts, 'refreshS': refresh_seconds(window, permissions)}
    return site['site_id'], meta


def envelope(meta, data):
    return JSONResponse({'meta': meta, 'data': data}, headers={'Cache-Control': 'no-store'})


async def json_body(request, note=False):
    if request.headers.get('content-type', '').split(';')[0].strip().lower() != 'application/json':
        raise AuthError(415, 'UNSUPPORTED_MEDIA_TYPE', 'Content-Type must be application/json.')
    try:
        raw = await request.body()
        if len(raw) > 8192:
            raise ValueError
        body = json.loads(raw)
        if not isinstance(body, dict):
            raise ValueError
        if note:
            if set(body) != {'text'} or not isinstance(body['text'], str) or not 1 <= len(body['text'].strip()) <= 2000:
                raise ValueError
            body['text'] = body['text'].strip()
        elif body:
            raise ValueError
        return body
    except (ValueError, UnicodeDecodeError):
        raise AuthError(400, 'INVALID_REQUEST', 'Invalid JSON body.')


# === routes/aps ===
"""Monitor S2: AP list. Queries return bounded summaries, not raw point arrays."""
import asyncio
import logging
import os
import json
from collections import Counter, defaultdict

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from app.db import query_influx
from app.auth import AuthError, require_user
from app.auth import session_response
pass
pass

aps_router = APIRouter(prefix='/api/v1/adwiser', tags=['Monitor'])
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
    """Return fresh, unambiguous positive associations only."""
    import re

    candidates = {}

    for row in rows:
        try:
            timestamp = epoch(row.get('time'))
            bssid = row['bssid']
            macs = json.loads(row['associated_macs_json'])

            if (
                timestamp is None
                or not 0 <= now - timestamp <= freshness_s*1000
                or row.get('oper_up') is not True
                or not isinstance(macs, list)
                or not all(
                    isinstance(mac, str)
                    and re.fullmatch(
                        r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}', mac
                    )
                    for mac in macs
                )
                or len(macs) != row.get('n_clients')
                or len(set(macs)) != len(macs)
            ):
                continue
        except (KeyError, ValueError, TypeError, OverflowError):
            continue

        for mac in macs:
            candidates.setdefault(mac, set()).add(bssid)

    return {
        mac: next(iter(bssids))
        for mac, bssids in candidates.items()
        if len(bssids) == 1
    }


def observed_memberships(rows, known_bssids, now):
    """Return conservative association evidence.

    Missing reports never establish disconnection.
    Conflicting simultaneous associations are unknown.
    """

    known = set(known_bssids)
    reports = {}
    candidates = {}
    unexpected = False

    for row in rows:

        try:
            timestamp = epoch(row.get('time'))
            bssid = row['bssid']
            macs = json.loads(row['associated_macs_json'])

            if (
                timestamp is None
                or not 0 <= now - timestamp <= 3000
                or type(row.get('oper_up')) is not bool
                or not isinstance(macs, list)
                or not all(
                    isinstance(mac, str)
                    and re.fullmatch(
                        r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}',
                        mac
                    )
                    for mac in macs
                )
                or len(macs) != row.get('n_clients')
                or len(set(macs)) != len(macs)
                or (not row['oper_up'] and macs)
            ):
                continue

        except (KeyError, ValueError, TypeError):
            continue

        if bssid not in known:
            unexpected = True
            continue

        reports[bssid] = timestamp

        for mac in macs:
            candidates.setdefault(mac, set()).add(bssid)

    memberships = {
        mac: next(iter(bssids))
        for mac, bssids in candidates.items()
        if len(bssids) == 1
    }

    ambiguous = {
        mac for mac, bssids in candidates.items()
        if len(bssids) > 1
    }

    complete = bool(
        known
        and known <= reports.keys()
        and not unexpected
        and max(reports.values()) - min(reports.values()) <= 1000
    )

    return memberships, ambiguous, set(reports), complete, reports


@aps_router.get('/aps')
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
        LEFT JOIN physical_ap p
            ON p.base_mac = a.base_mac
            AND p.site_id = a.site_id
        LEFT JOIN floor f
            ON f.floor_id = p.floor_id
            AND f.site_id = p.site_id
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


    # Group BSSID telemetry by physical AP.
    inventory = await db.fetch("""
        SELECT
            p.base_mac::text AS base_mac,
            a.bssid::text AS bssid,
            f.name AS floor_name
        FROM physical_ap p
        LEFT JOIN ap a
            ON a.base_mac = p.base_mac
            AND a.site_id = p.site_id
            AND a.retired_at IS NULL
        LEFT JOIN floor f
            ON f.floor_id = p.floor_id
            AND f.site_id = p.site_id
        WHERE p.site_id = $1
        ORDER BY p.base_mac, a.bssid
    """, site)

    by_bssid = {
        r['bssid']: r
        for r in rows
    }

    groups = {}
    mapped = set()

    for item in inventory:
        group = groups.setdefault(
            item['base_mac'],
            {
                'floor': item['floor_name'],
                'members': []
            }
        )

        member = by_bssid.get(item['bssid'])

        if member is not None:
            group['members'].append(member)
            mapped.add(item['bssid'])

    physical_rows = []

    for base_mac, group in groups.items():

        members = group['members']

        states = [
            m['status']['label']
            for m in members
        ]

        if states and all(x == 'Healthy' for x in states):
            health = {'label': 'Healthy', 'tone': 'good'}

        elif any(x in ('Healthy', 'Degraded') for x in states):
            health = {'label': 'Degraded', 'tone': 'warn'}

        elif states and all(x == 'Offline' for x in states):
            health = {'label': 'Offline', 'tone': 'crit'}

        else:
            health = {'label': 'Unknown', 'tone': 'neutral'}

        def total(key):
            values = [m.get(key) for m in members]

            if not values or any(v is None for v in values):
                return None

            return sum(values)

        def maximum(key):
            values = [
                m[key] for m in members
                if m.get(key) is not None
            ]

            return max(values) if values else None

        def combined(key):
            values = sorted({
                str(m[key]) for m in members
                if m.get(key) is not None
            })

            return ', '.join(values) or None

        agents = [
            m.get('agentState')
            for m in members
        ]

        if agents and all(x == 'connected' for x in agents):
            agent_state = 'connected'

        elif any(x == 'connected' for x in agents):
            agent_state = 'partial'

        else:
            agent_state = 'unknown'

        radios = [
            {
                **radio,
                'bssid': m['bssid'],
                'status': m['status']
            }
            for m in members
            for radio in m['radios']
        ]

        physical_rows.append({
            'apId': base_mac,
            'baseMac': base_mac,
            'name': base_mac,
            'status': health,
            'floor': group['floor'],
            'model': combined('model'),
            'ip': combined('ip'),
            'radios': radios,
            'radioCount': len(radios),
            'clients': total('clients'),
            'flows': total('flows'),
            'agentState': agent_state,
            'telemetryLagMs': maximum('telemetryLagMs'),
            'lastSeen': maximum('lastSeen')
        })

    unmapped_count = len(set(by_bssid) - mapped)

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
                'physicalRows': physical_rows,
                'unmappedBssidCount': unmapped_count,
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


# === routes/ap_detail ===
"""S3 AP details; SQL aggregates only, current association separate from chart range."""
import re
import asyncio
import json
import logging
import math
from collections import Counter, defaultdict

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from app.db import query_influx
from app.auth import AuthError, require_user
from app.auth import session_response
pass
pass

ap_detail_router = APIRouter(prefix='/api/v1/adwiser', tags=['Monitor'])
logger = logging.getLogger(__name__)


def refs(label, threshold):
    return [] if threshold is None else [{'label': label, 'value': threshold, 'tone': 'warn'}]


def aggregate_sql(table, where, step, columns, group=''):
    groups = f'{group}, ' if group else ''
    return (f"SELECT {groups}date_bin(INTERVAL '{step} seconds',time) AS bucket, {columns} "
            f"FROM {table} WHERE {where} GROUP BY {groups}bucket ORDER BY bucket")


def last_fields(fields):
    return ', '.join(f'last_value({f} ORDER BY time) AS {f}' for f in fields.split())


def radio_charts(row, samples, window, util_warn, retry_warn):
    util = chart(samples, window, '%', [('busy','Busy','busy'),('tx','TX','tx'),('rx','RX','rx'),('other','Other','other')])
    util['series'][0]['fill'] = True
    util['refs'] = refs('Warn', util_warn)
    throughput = chart([dict(r, tx=rate(r.get('tx_bytes')), rx=rate(r.get('rx_bytes'))) for r in samples], window, 'Mbps', [('rx','RX','rx'),('tx','TX','tx')])
    throughput['decimals'] = 2
    retries = chart(samples, window, '%', [('retry','Retry','retry'),('fail','Fail','fail')])
    retries['refs'] = refs('Retry warn', retry_warn)
    return {'radio':row['radio'],'label':row['band'],'util':util,'throughput':throughput,
            'retries':retries,'noise':chart(samples,window,'dBm',[('noise','Noise','noise')])}

@ap_detail_router.get('/aps/{bssid}')
async def ap_detail(
    bssid: str,
    request: Request,
    user=Depends(require_user)
):
    bssid = bssid.lower()

    if not re.fullmatch(
        r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}', bssid
    ):
        raise AuthError(
            400, 'INVALID_REQUEST', 'Invalid BSSID.'
        )

    db = request.app.state.pg_pool
    client = request.app.state.influx_client

    session = await session_response(db, user)
    permissions = session['permissions']

    scope_window(
        request.query_params, permissions, now_ms()
    )

    # Validate the selected site.
    sites = await db.fetch("""
        SELECT site_id FROM site
        ORDER BY name, site_id
    """)

    if not sites:
        raise AuthError(
            503, 'INTERNAL_ERROR', 'No sites configured.'
        )

    site = request.query_params.get(
        'site', sites[0]['site_id']
    )

    if site not in {s['site_id'] for s in sites}:
        raise AuthError(
            400, 'INVALID_REQUEST', 'Unknown site.'
        )

    # Retrieve AP inventory and location.
    ap = await db.fetchrow("""
        SELECT
            a.*,
            p.x_m AS physical_x_m,
            p.y_m AS physical_y_m,
            a.bssid::text AS mac_text,
            host(a.mgmt_ip) AS ip_text,
            f.name AS floor_name
        FROM ap a
        LEFT JOIN physical_ap p
            ON p.base_mac = a.base_mac
            AND p.site_id = a.site_id
        LEFT JOIN floor f
            ON f.floor_id = p.floor_id
            AND f.site_id = p.site_id
        WHERE a.bssid = $1::text::macaddr
            AND a.site_id = $2
            AND a.retired_at IS NULL
    """, bssid, site)

    if ap is None:
        raise AuthError(
            404, 'NOT_FOUND', 'Access point was not found.'
        )

    # Reuse the AP list health calculation.
    listing = json.loads(
        (await list_aps(request, user)).body
    )

    meta = listing['meta']
    permissions = meta['permissions']
    window = meta['window']

    now = (
        window['to']
        if window['range'] == 'live'
        else now_ms()
    )

    engineer = 'details.engineering' in permissions

    listed = next(
        (
            r for r in listing['data']['rows']
            if r['apId'] == bssid
        ),
        None
    )

    if listed is None:
        raise AuthError(
            404, 'NOT_FOUND', 'Access point was not found.'
        )

    step = window['bucketS']
    aid = literal(bssid)

    where = predicate(
        site, window['from'], window['to']
    )

    ap_where = f'{where} AND bssid={aid}'

    live = predicate(site, now - 10000, now)

    recent = (
        f'{predicate(site, now - 300000, now)}'
        f' AND bssid={aid}'
    )

    rules = {
        r['rule_id']: r
        for r in await db.fetch("""
            SELECT rule_id, threshold, duration_s, enabled
            FROM alert_rule
        """)
    }

    def threshold(key, default):
        r = rules.get(key)

        if r is None:
            return default

        return (
            number(r['threshold'])
            if r['enabled'] else None
        )

    violation = rules.get('r-flow-violation')

    duration = (
        max(1, violation['duration_s'])
        if violation and violation['enabled']
        else 30
    )

    flow_live = predicate(
        site,
        now - max(10000, duration * 1000),
        now
    )

    async def q(sql):
        return await query_influx(client, sql)

    async def empty():
        return []

    # Retrieve flow configuration using MAC-based identity.
    configs = {
        r['flow_id']: r
        for r in await db.fetch("""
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
            LEFT JOIN client c
                ON c.site_id = f.site_id
                AND c.mac = f.mac
            LEFT JOIN sla_class s
                ON s.sla_class_id = f.sla_class_id
            WHERE f.site_id = $1
                AND f.retired_at IS NULL
                AND f.managed IS TRUE
        """, site)
    }

    try:

        (
            radio_rows,
            associations,
            stations,
            current_flows,
            agent_rows,
            heartbeat,
            ack,
            lag
        ) = await asyncio.gather(

            q(aggregate_sql(
                'ap_radio', ap_where, step,
                'avg(util_busy_pct) AS busy,'
                'avg(util_tx_pct) AS tx,'
                'avg(util_rx_pct) AS rx,'
                'avg(util_other_pct) AS other,'
                'avg(tx_bytes) AS tx_bytes,'
                'avg(rx_bytes) AS rx_bytes,'
                'avg(tx_retry_pct) AS retry,'
                'avg(tx_fail_pct) AS fail,'
                'avg(noise_dbm) AS noise'
            )),

            q(radio_query(live)),

            q(f"""
                SELECT mac, max(time) AS seen,
                    {last_fields(
                        'bssid rssi_dbm snr_db tx_mcs nss '
                        'tx_phy_mbps tx_bytes rx_bytes tx_retry_pct'
                    )}
                FROM sta_link
                WHERE {live}
                GROUP BY mac
            """),

            q(f"""
                SELECT flow_id,
                    max(time) AS seen,
                    max(sla_state) AS worst
                FROM flow_kpi
                WHERE {flow_live}
                    AND bssid={aid}
                GROUP BY flow_id
            """),

            q(f"""
                SELECT {last_fields('uptime_s cpu_pct mem_mb')}
                FROM ap_agent
                WHERE {recent}
            """),

            q(f"""
                SELECT
                    {last_fields('heartbeat_ok msgs_ps lag_ms_p95')},
                    max(time) AS seen
                FROM ap_ingestion
                WHERE {recent}
            """) if engineer else empty(),

            q(aggregate_sql(
                'ack_fb', ap_where, step,
                'last_value(lat_p50_ms ORDER BY time) AS p50,'
                'last_value(lat_p95_ms ORDER BY time) AS p95,'
                'avg(missing_ps) AS missing,'
                'avg(late_ps) AS late'
            )) if engineer else empty(),

            q(aggregate_sql(
                'ap_ingestion',
                f'{predicate(site, now-3600000, now)} AND bssid={aid}',
                60,
                'max(lag_ms_p95) AS lag'
            )) if engineer else empty()
        )

        # Determine actual association independently of metrics.
        memberships = association_map(associations, now)

        metrics_by_mac = {
            r['mac']: r
            for r in stations
            if r.get('bssid') == bssid
            and 0 <= now - epoch(r['seen']) <= 3000
        }

        current_stas = {
            mac: metrics_by_mac.get(mac, {})
            for mac, associated in memberships.items()
            if associated == bssid
        }

        latest_flows = {
            r['flow_id']: r
            for r in current_flows
            if 0 <= now - epoch(r['seen']) <= 3000
        }

        current = {
            fid: latest_flows.get(fid, {})
            for fid, c in configs.items()
            if c['mac'] in current_stas
        }

        flow_rows, sparks = [], []

        if current:

            ids = ','.join(
                literal(i) for i in current
            )

            flow_where = (
                f'{ap_where} AND flow_id IN ({ids})'
            )

            spark_step = max(
                step,
                math.ceil(
                    (window['to'] - window['from']) / 40000
                )
            )

            flow_rows, sparks = await asyncio.gather(

                q(f"""
                    SELECT flow_id,
                        {last_fields(
                            'lat_p50_ms lat_p95_ms lat_p99_ms '
                            'jitter_ms thpt_mbps'
                        )},
                        sum(pkts) AS offered,
                        sum(lost_pkts) AS lost,
                        sum(deadline_miss) AS misses,
                        avg(
                            CASE
                                WHEN sla_state IN (0,1)
                                    THEN 100.0
                                WHEN sla_state=2
                                    THEN 0.0
                                ELSE NULL
                            END
                        ) AS compliance
                    FROM flow_kpi
                    WHERE {flow_where}
                    GROUP BY flow_id
                """),

                q(aggregate_sql(
                    'flow_kpi',
                    flow_where,
                    spark_step,
                    'last_value(lat_p95_ms ORDER BY time) AS p95,'
                    'avg(thpt_mbps) AS thpt',
                    'flow_id'
                ))
            )

    except Exception as exc:
        logger.exception('AP detail telemetry query failed')

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'Telemetry query failed or is unavailable.'
        ) from exc

    # Retrieve metadata for associated stations.
    inventory = {
        r['mac']: r
        for r in await db.fetch("""
            SELECT
                hostname,
                label,
                device_type,
                mac::text AS mac,
                mac_randomised
            FROM client
            WHERE site_id = $1
                AND mac::text = ANY($2::text[])
        """, site, list(current_stas))
    } if current_stas else {}

    counts = Counter(
        c['mac'] for c in configs.values()
    )

    clients = []

    rssi_warn = threshold('r-client-rssi', -70)
    retry_warn = threshold('r-client-retry', 10)

    for mac, r in current_stas.items():

        c = inventory.get(mac, {})

        rssi = number(r.get('rssi_dbm'))
        retry = number(r.get('tx_retry_pct'))

        weak = (
            (
                rssi is not None
                and rssi_warn is not None
                and rssi < rssi_warn
            )
            or (
                retry is not None
                and retry_warn is not None
                and retry > retry_warn
            )
        )

        clients.append({
            'staId': mac,
            'name': mac,
            'type': c.get('device_type', 'unknown'),
            'mac': mac_view(mac, permissions),
            'randomised': c.get('mac_randomised', False),
            'apId': bssid,
            'ap': bssid,
            'radio': bssid,
            'rssi': rssi,
            'snr': number(r.get('snr_db')),
            'mcs': number(r.get('tx_mcs')),
            'nss': number(r.get('nss')),
            'phyMbps': number(r.get('tx_phy_mbps')),
            'dl': rate(r.get('tx_bytes')),
            'ul': rate(r.get('rx_bytes')),
            'retry': retry,
            'flows': counts[mac],
            'connectionStatus': 'Connected',
        'connectedSince': None,
            'signal': (
                'warn' if weak
                else 'good' if rssi is not None
                else 'neutral'
            )
        })

    clients.sort(
        key=lambda c: (
            -((c['dl'] or 0) + (c['ul'] or 0)),
            c['staId']
        )
    )

    # Construct flow performance results.
    metrics = {
        r['flow_id']: r for r in flow_rows
    }

    histories = defaultdict(list)

    for r in sparks:
        histories[r['flow_id']].append(r)

    flows = []

    for fid in sorted(current):

        c = configs[fid]
        r = metrics.get(fid, {})

        bound = number(c['lat_bound_ms'])
        p95 = number(r.get('lat_p95_ms'))
        offered = number(r.get('offered'))
        lost = number(r.get('lost'))

        label, tone = {
            0: ('In SLA', 'good'),
            1: ('At risk', 'warn'),
            2: ('Violating', 'crit')
        }.get(
            current[fid].get('worst'),
            ('Unknown', 'neutral')
        )

        flows.append({
            'flowId': fid,
            'name': c['name'],
            'status': status(label, tone),
            'slaClass': c['sla_name'],
            'client': (
                c['mac']
            ),
            'staId': c['mac'],
            'ap': bssid,
            'apId': bssid,
            'direction': c['direction'],
            'p50': number(r.get('lat_p50_ms')),
            'p95': p95,
            'p99': number(r.get('lat_p99_ms')),
            'bound': bound,
            'jitter': number(r.get('jitter_ms')),
            'thpt': number(r.get('thpt_mbps')),
            'minThpt': number(c['min_thpt_mbps']),
            'lossPct': (
                100 * lost / offered
                if offered and lost is not None
                else None
            ),
            'deadlineMiss': number(r.get('misses')),
            'compliance': number(r.get('compliance')),
            'margin': (
                p95 / bound
                if p95 is not None and bound
                else None
            ),
            'spark': [
                number(x.get('p95' if bound else 'thpt'))
                for x in histories[fid]
            ][-40:]
        })

    radios = [
        radio_charts(
            r,
            radio_rows,
            window,
            threshold('r-ap-util', 60),
            threshold('r-ap-retry', 10)
        )
        for r in listed['radios']
    ]

    a = agent_rows[0] if agent_rows else {}
    h = heartbeat[0] if heartbeat else {}

    loc = ap['floor_name'] or 'Unassigned'

    if ap['physical_x_m'] is not None and ap['physical_y_m'] is not None:
        loc += (
            f" ({float(ap['physical_x_m']):g} m, "
            f"{float(ap['physical_y_m']):g} m)"
        )

    result = {
        'summary': {
            'apId': bssid,
            'bssid': bssid,
            'name': bssid,
            'status': listed['status'],
            'model': ap['model'],
            'vendor': ap['vendor'],
            'firmware': ap['fw_version'],
            'location': loc,
            'mac': mac_view(ap['mac_text'], permissions),
            'ip': ap['ip_text'],
            'uptimeS': number(a.get('uptime_s')),
            'agentVersion': ap['agent_version'],
            'radios': ', '.join(r['radio'] for r in radios),
            'clients': listed['clients'],
            'flows': len(flows),
            'switchPort': None,
            'linkUp': None,
            'linkSpeedMbps': None
        },

        'radios': radios,

        'clients': (
            clients[:5]
            if 'mac.full' in permissions
            else []
        ),

        'clientsTotal': len(clients),

        'flows': (
            flows
            if 'mac.full' in permissions
            else []
        )
    }

    if engineer:

        lag_window = {
            'from': now - 3600000,
            'to': now,
            'bucketS': 60
        }

        latency = chart(
            ack, window, 'ms',
            [('p50', 'P50', 'p50'), ('p95', 'P95', 'p95')]
        )

        latency['refs'] = refs(
            'ACK warn', threshold('r-ack-lat', 5)
        )

        latency['notes'] = (
            'Last reported percentile in each bucket; '
            'not a recomputed packet-level percentile.'
        )

        result['agent'] = {
            'heartbeat': (
                h.get('heartbeat_ok') is True
                and h.get('seen') is not None
                and 0 <= now - epoch(h['seen']) <= 3000
            ),
            'msgsPs': number(h.get('msgs_ps')),
            'lagP95Ms': number(h.get('lag_ms_p95')),
            'cpuPct': number(a.get('cpu_pct')),
            'memMb': number(a.get('mem_mb')),
            'lagSpark': chart(
                lag, lag_window, 'ms',
                [('lag', 'Lag', 'lag')]
            )
        }

        result['agent']['lagSpark']['notes'] = (
            'Maximum reported p95 in each minute.'
        )

        result['ack'] = {
            'latency': latency,
            'missingPs': chart(
                ack, window, '/s',
                [
                    ('missing', 'Missing', 'missing'),
                    ('late', 'Late', 'late')
                ]
            )
        }

    else:
        result['agent'] = {
            'heartbeat': (
                listed['agentState'] == 'connected'
            ),
            'msgsPs': None,
            'lagP95Ms': None,
            'cpuPct': None,
            'memMb': None,
            'lagSpark': chart(
                [], window, 'ms',
                [('lag', 'Lag', 'lag')]
            )
        }

    return JSONResponse(
        content={
            'meta': meta,
            'data': result
        },
        headers={'Cache-Control': 'no-store'}
    )


# === routes/clients ===
"""List currently associated stations, including idle clients."""

import asyncio
import json
import logging
import operator

from fastapi import APIRouter, Depends, Request
from app.db import query_influx
from app.auth import AuthError, require_user
pass
pass
pass


clients_router = APIRouter(prefix='/api/v1/adwiser', tags=['Monitor'])
logger = logging.getLogger(__name__)

CLIENT_TYPES = ['robot', 'camera', 'laptop', 'phone', 'unknown']

FRESH_MS = 3000

OPS = {
    '<': operator.lt,
    '>': operator.gt,
    '<=': operator.le,
    '>=': operator.ge,
    '=': operator.eq
}


def latest_links_sql(site, now):
    return f'''
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY mac, bssid
                ORDER BY time DESC
            ) AS rn
            FROM sta_link
            WHERE {predicate(site, now-10000, now)}
        ) AS ranked
        WHERE rn=1
    '''


def breach(rules, key, value, default_op, default_threshold):

    if value is None:
        return False

    rule = rules.get(key)

    if rule is None:
        return OPS[default_op](value, default_threshold)

    threshold = number(rule['threshold'])
    compare = OPS.get(rule['operator'])

    return bool(
        rule['enabled']
        and threshold is not None
        and compare
        and compare(value, threshold)
    )


def client_row(c, mac, bssid, link, flow_count, rules, permissions):

    rssi = number(link.get('rssi_dbm'))
    retry = number(link.get('tx_retry_pct'))

    weak = (
        breach(rules, 'r-client-rssi', rssi, '<', -70)
        or breach(rules, 'r-client-retry', retry, '>', 10)
    )

    return {
        'staId': mac,
        'name': mac,
        'type': c.get('device_type') or 'unknown',
        'mac': mac_view(mac, permissions),
        'randomised': bool(c.get('mac_randomised', False)),

        'apId': bssid,
        'ap': bssid,
        'bssid': bssid,
        'radio': bssid,

        'rssi': rssi,
        'snr': number(link.get('snr_db')),
        'mcs': number(link.get('tx_mcs')),
        'nss': number(link.get('nss')),
        'phyMbps': number(link.get('tx_phy_mbps')),

        'dl': rate(link.get('tx_bytes')),
        'ul': rate(link.get('rx_bytes')),
        'retry': retry,

        'flows': flow_count,
        'connectionStatus': 'Connected',
        'connectedSince': None,

        'signal': (
            'warn' if weak
            else 'neutral' if rssi is None and retry is None
            else 'good'
        )
    }


@clients_router.get('/clients')
async def list_clients(
    request: Request,
    user=Depends(require_user)
):

    db = request.app.state.pg_pool
    influx = request.app.state.influx_client

    site, meta = await scope(request, user)

    permissions = meta['permissions']

    if 'mac.full' not in permissions:
        raise AuthError(
            403,
            'FORBIDDEN',
            'Full MAC visibility is required.'
        )

    now = now_ms()

    # Retrieve registered BSSIDs.
    aps = {
        r['bssid']
        for r in await db.fetch('''
            SELECT bssid::text AS bssid
            FROM ap
            WHERE site_id=$1
                AND retired_at IS NULL
        ''', site)
    }

    # Retrieve number of managed flows per client.
    flow_counts = {
        r['mac']: r['n']
        for r in await db.fetch('''
            SELECT
                mac::text AS mac,
                count(*) AS n
            FROM flow
            WHERE site_id=$1
                AND managed IS TRUE
                AND retired_at IS NULL
            GROUP BY mac
        ''', site)
    }

    rules = {
        r['rule_id']: r
        for r in await db.fetch('''
            SELECT rule_id, operator, threshold, enabled
            FROM alert_rule
            WHERE rule_id IN (
                'r-client-rssi',
                'r-client-retry'
            )
        ''')
    }

    # Retrieve current association and link telemetry.
    try:

        associations, links = await asyncio.gather(
            query_influx(
                influx,
                radio_query(
                    predicate(site, now-10000, now)
                )
            ),
            query_influx(
                influx,
                latest_links_sql(site, now)
            )
        )

    except Exception as exc:

        logger.exception('Client telemetry query failed')

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'Telemetry is unavailable.'
        ) from exc

    # Current station association is determined by ap_radio.
    memberships, ambiguous, fresh_bssids, complete, _ = (
        observed_memberships(associations, aps, now)
    )

    # Newly discovered BSSIDs need not wait for inventory sync.
    aps.update(memberships.values())

    link_map = {}

    for r in links:

        seen = epoch(r.get('time'))

        if (
            seen is not None
            and 0 <= now-seen <= FRESH_MS
            and memberships.get(r['mac']) == r['bssid']
        ):
            link_map[r['mac']] = r

    # Retrieve station metadata from PostgreSQL.
    inventory = await db.fetch('''
        SELECT
            mac::text AS mac,
            hostname,
            label,
            device_type,
            mac_randomised
        FROM client
        WHERE site_id=$1
    ''', site)

    clients = {
        r['mac']: dict(r)
        for r in inventory
    }


    states = {
        r['mac']: r
        for r in await db.fetch("""
            SELECT *,
                mac::text AS mac,
                bssid::text AS current_bssid
            FROM client_association_state
            WHERE site_id=$1
        """, site)
    }

    rows = []

    for mac in sorted(set(clients) | set(memberships)):

        bssid = memberships.get(mac)
        saved = states.get(mac)

        row = client_row(
            clients.get(mac, {}),
            mac,
            bssid,
            link_map.get(mac, {}),
            flow_counts.get(mac, 0),
            rules,
            permissions
        )

        state = 'Unknown'
        observed_since = None

        if bssid is not None:

            state = 'Connected'

            if (
                saved
                and saved['status'] == 'Connected'
                and saved['current_bssid'] == bssid
                and now - epoch(saved['checked_at']) <= 3000
            ):
                observed_since = epoch(
                    saved['observed_since']
                )

        elif complete and mac not in ambiguous:

            state = 'Disconnected'

        row.update({
            'connectionStatus': state,
            'connectedSince': None,
            'observedSince': observed_since,
            'lastConfirmedAt': (
                epoch(saved['last_confirmed_at'])
                if saved else None
            )
        })

        rows.append(row)

    return envelope(meta, {
        'rows': rows,

        'aps': [
            {'apId': bssid, 'name': bssid}
            for bssid in sorted(aps)
        ],

        'types': CLIENT_TYPES,

        'associationCoverage': {
            'knownBssids': len(aps),
            'reportingBssids': len(aps & fresh_bssids),
            'complete': complete
        }
    })


# === routes/client_detail ===
"""S4 client drawer. Current identity and scoped historical charts."""

import asyncio
import json
import logging
import math
import re

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from app.db import query_influx
from app.auth import AuthError, require_user
pass
pass
pass


client_detail_router = APIRouter(prefix='/api/v1/adwiser', tags=['Monitor'])
logger = logging.getLogger(__name__)


def association_history(events, aps, start, end):
    """Only observed association/roam events establish a span."""

    spans, markers = [], []
    active, opened = None, None

    for e in events:

        t = epoch(e['ts'])

        if t is None or t >= end:
            continue

        if (
            active
            and opened is not None
            and max(opened, start) < min(t, end)
        ):
            spans.append({
                'apId': active,
                'ap': aps.get(active, active),
                'from': max(opened, start),
                'to': min(t, end)
            })

        active = (
            e['event_ap']
            if e['type'] in (
                'association',
                'association_observed',
                'roam'
            )
            else None
        )

        opened = t if active else None

        if e['type'] == 'roam' and t >= start:
            markers.append({
                't': t,
                'label': e['message'],
                'kind': 'roam'
            })

    if (
        active
        and opened is not None
        and max(opened, start) < end
    ):
        spans.append({
            'apId': active,
            'ap': aps.get(active, active),
            'from': max(opened, start),
            'to': end
        })

    return spans, markers


def flow_row(c, r, current, history, identity, aps):

    p95 = number(r.get('p95'))
    bound = number(c['lat_bound_ms'])

    offered = number(r.get('offered'))
    lost = number(r.get('lost'))

    state = current.get('worst')

    label, tone = {
        0: ('In SLA', 'good'),
        1: ('At risk', 'warn'),
        2: ('Violating', 'crit')
    }.get(state, ('Unknown', 'neutral'))

    aid = identity.get('apId')

    return {
        'flowId': c['flow_id'],
        'name': c['name'],
        'status': status(label, tone),

        'slaClass': c['sla_name'],
        'client': identity['name'],
        'staId': identity['staId'],

        'ap': aps.get(aid, aid) if aid else 'Unknown',
        'apId': aid,

        'direction': c['direction'],

        'p50': number(r.get('p50')),
        'p95': p95,
        'p99': number(r.get('p99')),

        'bound': bound,
        'jitter': number(r.get('jitter')),
        'thpt': number(r.get('thpt')),
        'minThpt': number(c['min_thpt_mbps']),

        'lossPct': (
            100 * lost / offered
            if offered and lost is not None
            else None
        ),

        'deadlineMiss': number(r.get('misses')),
        'compliance': number(r.get('compliance')),

        'margin': (
            p95 / bound
            if p95 is not None and bound and bound > 0
            else None
        ),

        'spark': [
            number(
                s.get('p95' if bound is not None else 'thpt')
            )
            for s in history
        ][-40:]
    }


@client_detail_router.get('/clients/{mac}')
async def client_detail(
    mac: str,
    request: Request,
    user=Depends(require_user)
):

    mac = mac.lower()

    if not re.fullmatch(
        r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}', mac
    ):
        raise AuthError(
            400, 'INVALID_REQUEST',
            'Invalid station MAC.'
        )

    db = request.app.state.pg_pool
    influx = request.app.state.influx_client

    # Reuse verified site scope and association state.
    listing = json.loads(
        (await list_clients(request, user)).body
    )

    meta = listing['meta']
    window = meta['window']
    site = meta['site']['siteId']

    now = now_ms()

    row = next(
        (
            r for r in listing['data']['rows']
            if r['staId'] == mac
        ),
        None
    )

    if row is None:
        raise AuthError(
            404, 'NOT_FOUND',
            'Client was not found.'
        )

    aps = {
        a['apId']: a['name']
        for a in listing['data']['aps']
    }

    # Retrieve client information.
    c = await db.fetchrow('''
        SELECT owner, host(ip) AS ip
        FROM client
        WHERE site_id=$1
            AND mac=$2::text::macaddr
    ''', site, mac)

    identity = {
        k: row[k]
        for k in (
            'staId', 'name', 'type', 'mac',
            'randomised', 'ap', 'apId',
            'connectionStatus', 'observedSince',
            'lastConfirmedAt'
        )
    }

    identity.update(
        owner=c['owner'] if c else None,
        ip=c['ip'] if c else None,
        channel=None
    )

    # Retrieve recorded association and roaming events.
    events = await db.fetch('''
        WITH history AS (
            SELECT
                event_id,
                ts,
                type,
                message,
                COALESCE(
                    details->>'to_bssid',
                    details->>'bssid'
                ) AS event_ap
            FROM event
            WHERE site_id=$1
                AND entity_type='client'
                AND entity_id=$2
                AND type IN (
                    'association',
                    'disassociation',
                    'association_observed',
                    'association_unknown',
                    'roam'
                )
                AND ts < to_timestamp(
                    $4::double precision/1000
                )
        ),

        prior AS (
            SELECT *
            FROM history
            WHERE ts < to_timestamp(
                $3::double precision/1000
            )
            ORDER BY ts DESC, event_id DESC
            LIMIT 1
        )

        SELECT * FROM prior

        UNION ALL

        SELECT * FROM history
        WHERE ts >= to_timestamp(
            $3::double precision/1000
        )

        ORDER BY ts, event_id

    ''', site, mac, window['from'], window['to'])

    spans, markers = association_history(
        events, aps, window['from'], window['to']
    )

    # Retrieve managed flow configuration.
    configs = await db.fetch('''
        SELECT
            f.flow_id,
            f.name,
            f.direction,
            s.name AS sla_name,
            s.lat_bound_ms,
            s.min_thpt_mbps

        FROM flow f

        LEFT JOIN sla_class s
            ON s.sla_class_id=f.sla_class_id

        WHERE f.site_id=$1
            AND f.mac=$2::text::macaddr
            AND f.managed IS TRUE
            AND f.retired_at IS NULL

        ORDER BY f.flow_id

    ''', site, mac)

    rules = {
        r['rule_id']: r
        for r in await db.fetch('''
            SELECT
                rule_id,
                threshold,
                enabled,
                duration_s
            FROM alert_rule
            WHERE rule_id IN (
                'r-client-rssi',
                'r-flow-violation'
            )
        ''')
    }

    step = window['bucketS']

    where = predicate(
        site, window['from'], window['to']
    )

    sw = f'{where} AND mac={literal(mac)}'

    async def q(sql):
        return await query_influx(influx, sql)

    try:

        # Historical station telemetry across all BSSIDs.
        link = await q(f'''
            SELECT
                date_bin(
                    INTERVAL '{step} seconds',
                    time
                ) AS bucket,

                avg(rssi_dbm) AS rssi,

                last_value(
                    tx_mcs ORDER BY time
                ) AS mcs,

                avg(tx_bytes) AS tx,
                avg(rx_bytes) AS rx

            FROM sta_link
            WHERE {sw}
            GROUP BY bucket
            ORDER BY bucket
        ''')

        # Retrieve channel and band from AP inventory.
        if row['apId']:

            channel = await db.fetchrow('''
                SELECT band, channel
                FROM ap
                WHERE site_id=$1
                    AND bssid=$2::text::macaddr
                    AND retired_at IS NULL
            ''', site, row['apId'])

            if channel:
                identity['channel'] = (
                    f"{channel['band']} ch "
                    f"{channel['channel']}"
                )

        metrics, current, history = [], [], []

        if configs:

            ids = ','.join(
                literal(f['flow_id'])
                for f in configs
            )

            fw = f'{where} AND flow_id IN ({ids})'

            v = rules.get('r-flow-violation')

            duration = (
                max(1, v['duration_s'])
                if v and v['enabled']
                else 30
            )

            live = predicate(
                site,
                now-max(10000, duration*1000),
                now
            )

            spark_step = max(
                step,
                math.ceil(
                    (window['to']-window['from'])/40000
                )
            )

            metrics, current, history = await asyncio.gather(

                # Historical flow performance.
                q(f'''
                    SELECT
                        flow_id,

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

                        sum(pkts) AS offered,
                        sum(lost_pkts) AS lost,
                        sum(deadline_miss) AS misses,

                        avg(
                            CASE
                                WHEN sla_state IN (0,1)
                                    THEN 100.0
                                WHEN sla_state=2
                                    THEN 0.0
                                ELSE NULL
                            END
                        ) AS compliance

                    FROM flow_kpi
                    WHERE {fw}
                    GROUP BY flow_id
                '''),

                # Current status at the associated BSSID.
                q(f'''
                    SELECT
                        flow_id,
                        bssid,
                        max(time) AS seen,
                        max(sla_state) AS worst
                    FROM flow_kpi
                    WHERE {live}
                        AND flow_id IN ({ids})
                        AND bssid={literal(row['apId'])}
                    GROUP BY flow_id, bssid
                '''),

                # Historical chart values.
                q(f'''
                    SELECT
                        flow_id,

                        date_bin(
                            INTERVAL '{spark_step} seconds',
                            time
                        ) AS bucket,

                        last_value(
                            lat_p95_ms ORDER BY time
                        ) AS p95,

                        avg(thpt_mbps) AS thpt

                    FROM flow_kpi
                    WHERE {fw}
                    GROUP BY flow_id, bucket
                    ORDER BY bucket
                ''')
            )

    except Exception as exc:

        logger.exception('Client detail telemetry query failed')

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'Telemetry query failed or is unavailable.'
        ) from exc

    # RSSI chart.
    rssi = chart(
        link, window, 'dBm',
        [('rssi', 'RSSI', 'rssi')]
    )

    rssi.update(
        yMin=-95,
        yMax=-40,
        markers=markers
    )

    rule = rules.get('r-client-rssi')

    threshold = (
        -70 if rule is None
        else number(rule['threshold'])
        if rule['enabled']
        else None
    )

    rssi['refs'] = (
        [{
            'label': 'RSSI warn',
            'value': threshold,
            'tone': 'warn'
        }]
        if threshold is not None
        else []
    )

    # MCS chart.
    mcs = chart(
        link, window, '',
        [('mcs', 'TX MCS', 'mcs')]
    )

    mcs.update(yMin=0, yMax=11, decimals=0)

    # Uplink and downlink throughput charts.
    ul = chart(
        [
            dict(
                r,
                dl=rate(r.get('tx')),
                ul=rate(r.get('rx'))
            )
            for r in link
        ],
        window,
        'Mbps',
        [
            ('ul', 'Uplink', 'ul'),
            ('dl', 'Downlink', 'dl')
        ]
    )

    ul['decimals'] = 2

    by_metric = {
        r['flow_id']: r
        for r in metrics
    }

    by_current = {
        r['flow_id']: r
        for r in current
        if r.get('seen') is not None
        and 0 <= now-epoch(r['seen']) <= 3000
        and r.get('bssid') == row['apId']
    }

    by_history = {}

    for r in history:
        by_history.setdefault(
            r['flow_id'], []
        ).append(r)

    flows = [
        flow_row(
            f,
            by_metric.get(f['flow_id'], {}),
            by_current.get(f['flow_id'], {}),
            by_history.get(f['flow_id'], []),
            identity,
            aps
        )
        for f in configs
    ]

    return JSONResponse(
        content={
            'meta': meta,
            'data': {
                'identity': identity,
                'rssi': rssi,
                'association': spans,
                'mcs': mcs,
                'ul': ul,
                'flows': flows
            }
        },
        headers={'Cache-Control': 'no-store'}
    )


# === routes/flows ===
"""SLA ledger and flow detail. All telemetry reads are site scoped."""

import asyncio
import math

from fastapi import APIRouter, Depends, Request

from app.db import query_influx
from app.auth import AuthError, require_user
pass
pass
pass


flows_router = APIRouter(
    prefix='/api/v1/adwiser',
    tags=['Monitor flows']
)


def row_for(f, t, ap_names, permissions, now):

    seen = epoch(t.get('seen'))
    aid = t.get('associated_bssid')

    fresh = (
        seen is not None
        and 0 <= now-seen <= 5000
        and aid is not None
        and t.get('bssid') == aid
    )

    # Preserve historical totals when current telemetry is stale.
    if not fresh:
        t = {
            k: t[k]
            for k in (
                'offered', 'lost',
                'misses', 'compliance'
            )
            if k in t
        }

    bound = number(f['lat_bound_ms'])
    p95 = number(t.get('p95'))

    state = {
        0: status('In SLA', 'good'),
        1: status('At risk', 'warn'),
        2: status('Violating', 'crit')
    }.get(
        t.get('sla_state'),
        status('Unknown', 'neutral')
    )

    offered = number(t.get('offered'))
    lost = number(t.get('lost'))

    row = {
        'flowId': f['flow_id'],
        'name': f['name'],
        'status': state,
        'slaClass': f['sla_name'],

        'client': (
            f['mac_text']
        ),

        'staId': f['mac_text'],

        'ap': ap_names.get(aid, aid),
        'apId': aid,

        'direction': f['direction'],

        'p50': number(t.get('p50')),
        'p95': p95,
        'p99': number(t.get('p99')),

        'bound': bound,
        'jitter': number(t.get('jitter')),
        'thpt': number(t.get('thpt')),
        'minThpt': number(f['min_thpt_mbps']),

        'lossPct': (
            100*lost/offered
            if offered and lost is not None
            else None
        ),

        'deadlineMiss': number(t.get('misses')),
        'compliance': number(t.get('compliance')),

        'margin': (
            p95/bound
            if p95 is not None and bound and bound > 0
            else None
        ),

        'spark': []
    }

    if 'details.engineering' in permissions:
        row['queueDepth'] = number(t.get('depth_pkts'))

    return row


async def ledger(
    request,
    user,
    selected_flow=None,
    include_sparks=True
):

    db = request.app.state.pg_pool
    influx = request.app.state.influx_client

    site, meta = await scope(request, user)

    if 'mac.full' not in meta['permissions']:
        raise AuthError(
            403,
            'FORBIDDEN',
            'Full MAC visibility is required.'
        )

    now = now_ms()
    w = meta['window']

    # Retrieve configured flows and client metadata.
    flow_sql = '''
        SELECT
            f.*,
            f.mac::text AS mac_text,

            s.name AS sla_name,
            s.lat_bound_ms,
            s.min_thpt_mbps,
            s.max_loss_pct,
            s.max_jitter_ms,
            s.lat_percentile,
            s.eval_window_s,

            c.hostname,
            c.label

        FROM flow f

        JOIN client c
            ON c.site_id=f.site_id
            AND c.mac=f.mac

        LEFT JOIN sla_class s
            ON s.sla_class_id=f.sla_class_id

        WHERE f.site_id=$1
            AND f.managed IS TRUE
            AND f.retired_at IS NULL
    '''

    flow_args = [site]

    if selected_flow is not None:
        flow_sql += ' AND f.flow_id=$2'
        flow_args.append(selected_flow)

    flows = await db.fetch(
        flow_sql+' ORDER BY f.flow_id',
        *flow_args
    )

    aps = await db.fetch('''
        SELECT
            bssid::text AS bssid,
            bssid::text AS name
        FROM ap
        WHERE site_id=$1
            AND retired_at IS NULL
        ORDER BY bssid
    ''', site)

    ap_names = {
        a['bssid']: a['name']
        for a in aps
    }

    where = predicate(
        site, w['from'], w['to']
    )

    telemetry_filter = (
        f' AND flow_id={literal(selected_flow)}'
        if selected_flow is not None
        else ''
    )

    flow_where = where + telemetry_filter

    duration = await db.fetchval('''
        SELECT duration_s
        FROM alert_rule
        WHERE rule_id='r-flow-violation'
    ''')

    recent = (
        predicate(
            site,
            now-max(5, duration or 30)*1000,
            now
        )
        + telemetry_filter
    )

    if selected_flow is not None and not flows:
        return site, meta, flows, [], aps

    # Historical packet counts and SLA compliance.
    aggregate_sql = f'''
        SELECT
            flow_id,

            sum(pkts) AS offered,
            sum(lost_pkts) AS lost,
            sum(deadline_miss) AS misses,

            avg(
                CASE
                    WHEN sla_state=2 THEN 0.0
                    WHEN sla_state IN (0,1) THEN 100.0
                    ELSE NULL
                END
            ) AS compliance,

            count(CASE WHEN sla_state IN (0,1,2)
                       THEN 1 ELSE NULL END) AS _n_compliance

        FROM flow_kpi
        WHERE {flow_where}
        GROUP BY flow_id
    '''

    # Current telemetry, independently grouped by BSSID.
    latest_sql = f'''
        SELECT
            flow_id,
            bssid,
            max(time) AS seen,
            max(sla_state) AS sla_state,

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
            ) AS thpt

        FROM flow_kpi

        WHERE {recent}

        GROUP BY flow_id, bssid
    '''

    aggregate, latest, associations = await asyncio.gather(

        bounded_monitor_query(
            influx, aggregate_sql, site, w['from'], w['to'],
            ('flow_id',),
            {'offered': 'sum', 'lost': 'sum', 'misses': 'sum',
             'compliance': 'avg'}
        ),

        query_influx(influx, latest_sql),

        query_influx(
            influx,
            radio_query(
                predicate(site, now-10000, now)
            )
        )
    )

    memberships = association_map(associations, now)

    totals = {
        r['flow_id']: r
        for r in aggregate
    }

    current = {
        (r['flow_id'], r['bssid']): r
        for r in latest
    }

    rows = []

    for f in flows:

        t = dict(totals.get(f['flow_id'], {}))

        bssid = memberships.get(f['mac_text'])

        t.update(
            current.get(
                (f['flow_id'], bssid),
                {}
            )
        )

        t['associated_bssid'] = bssid

        rows.append(
            row_for(
                f,
                t,
                ap_names,
                meta['permissions'],
                now
            )
        )

    # Retrieve historical sparklines.
    if rows and include_sparks:

        spark_step = max(
            w['bucketS'],
            math.ceil(
                (w['to']-w['from'])/40000
            )
        )

        sparks = await query_influx(influx, f'''
            SELECT
                flow_id,

                date_bin(
                    INTERVAL '{spark_step} seconds',
                    time
                ) AS bucket,

                last_value(
                    lat_p95_ms ORDER BY time
                ) AS p95,

                avg(thpt_mbps) AS thpt

            FROM flow_kpi

            WHERE {flow_where}

            GROUP BY flow_id, bucket
            ORDER BY bucket
        ''')

        by_flow = {}

        for s in sparks:
            by_flow.setdefault(
                s['flow_id'], []
            ).append(s)

        for row in rows:

            field = (
                'p95'
                if row['bound'] is not None
                else 'thpt'
            )

            row['spark'] = [
                number(s.get(field))
                for s in by_flow.get(
                    row['flowId'], []
                )
            ][-40:]

    # Retrieve queue depth for engineering users.
    if 'details.engineering' in meta['permissions']:

        queues = await query_influx(influx, f'''
            SELECT
                flow_id,
                bssid,
                max(time) AS seen,

                last_value(
                    depth_pkts ORDER BY time
                ) AS depth

            FROM ctrl_queue

            WHERE {predicate(site, now-5000, now)}
                {telemetry_filter}

            GROUP BY flow_id, bssid
        ''')

        depth = {
            (r['flow_id'], r['bssid']): number(r['depth'])
            for r in queues
            if r.get('seen') is not None
            and 0 <= now-epoch(r['seen']) <= 3000
        }

        for row in rows:
            row['queueDepth'] = depth.get(
                (row['flowId'], row['apId'])
            )

    # Prioritise violating and at-risk flows.
    rank = {
        'Violating': 0,
        'At risk': 1,
        'In SLA': 2,
        'Unknown': 3
    }

    rows.sort(
        key=lambda r: (
            rank[r['status']['label']],
            -(
                r['margin']
                if r['margin'] is not None
                else -1
            ),
            r['flowId']
        )
    )

    return site, meta, flows, rows, aps


@flows_router.get('/flows')
async def flow_list(
    request: Request,
    user=Depends(require_user)
):

    site, meta, flows, rows, aps = await ledger(
        request, user
    )

    counts = {
        k: sum(
            r['status']['label'] == k
            for r in rows
        )
        for k in (
            'In SLA', 'At risk', 'Violating'
        )
    }

    ul = sum(
        f['direction'] == 'uplink'
        for f in flows
    )

    dl = len(flows)-ul

    kpis = [
        {
            'id': 'S5-W1a',
            'label': 'Managed flows',
            'value': str(len(flows)),
            'context': f'{ul} uplink, {dl} downlink',
            'tone': 'neutral'
        },
        {
            'id': 'S5-W1b',
            'label': 'In SLA now',
            'value': str(counts['In SLA']),
            'context': 'Current telemetry',
            'tone': 'good',
            'link': '/flows?status=in-sla'
        },
        {
            'id': 'S5-W1c',
            'label': 'At risk',
            'value': str(counts['At risk']),
            'context': 'Current telemetry',
            'tone': 'warn',
            'link': '/flows?status=at-risk'
        },
        {
            'id': 'S5-W1d',
            'label': 'Violating',
            'value': str(counts['Violating']),
            'context': 'Current telemetry',
            'tone': 'crit',
            'link': '/flows?status=violating'
        }
    ]

    return envelope(meta, {
        'kpis': kpis,
        'rows': rows,

        'classes': sorted({
            f['sla_name']
            for f in flows
            if f['sla_name']
        }),

        'aps': [
            a['name'] for a in aps
        ]
    })


@flows_router.get('/flows/{flow_id}')
async def flow_detail(
    flow_id: str,
    request: Request,
    user=Depends(require_user)
):

    site, meta, flows, rows, aps = await ledger(
        request,
        user,
        selected_flow=flow_id,
        include_sparks=False
    )

    f = next(
        (
            f for f in flows
            if f['flow_id'] == flow_id
        ),
        None
    )

    if f is None:
        raise AuthError(
            404, 'NOT_FOUND',
            'Flow not found.'
        )

    row = next(
        r for r in rows
        if r['flowId'] == flow_id
    )

    w = meta['window']

    where = (
        predicate(site, w['from'], w['to'])
        + ' AND flow_id='
        + literal(flow_id)
    )

    step = w['bucketS']
    influx = request.app.state.influx_client

    # Historical performance.
    samples_sql = f'''
        SELECT

            date_bin(
                INTERVAL '{step} seconds',
                time
            ) AS bucket,

            last_value(
                lat_p50_ms ORDER BY time
            ) AS p50,

            last_value(
                lat_p95_ms ORDER BY time
            ) AS p95,

            last_value(
                lat_p99_ms ORDER BY time
            ) AS p99,

            avg(thpt_mbps) AS thpt,
            count(thpt_mbps) AS _n_thpt,
            avg(jitter_ms) AS jitter,
            count(jitter_ms) AS _n_jitter,
            max(lat_max_ms) AS max_latency,

            sum(pkts) AS pkts,
            sum(lost_pkts) AS lost,
            sum(deadline_miss) AS misses,

            max(sla_state) AS state

        FROM flow_kpi

        WHERE {where}

        GROUP BY bucket
        ORDER BY bucket
    '''

    hist_sql = f'''
        SELECT
            le_ms,
            sum(count) AS n,
            count(*) AS samples
        FROM flow_lat_hist
        WHERE {where}
        GROUP BY le_ms
    '''

    async def no_rows():
        return []

    engineering = (
        'details.engineering' in meta['permissions']
    )

    queue_sql = f'''
        SELECT
            date_bin(
                INTERVAL '{step} seconds',
                time
            ) AS bucket,

            last_value(
                depth_pkts ORDER BY time
            ) AS depth,

            avg(drops_ps) AS drops,
            count(drops_ps) AS _n_drops

        FROM ctrl_queue
        WHERE {where}

        GROUP BY bucket
        ORDER BY bucket
    '''

    slot_sql = f'''
        SELECT
            date_bin(
                INTERVAL '{step} seconds',
                time
            ) AS bucket,

            avg(slots_alloc) AS alloc,
            count(slots_alloc) AS _n_alloc,
            avg(slots_used) AS used,
            count(slots_used) AS _n_used

        FROM sched_flow

        WHERE {where}

        GROUP BY bucket
        ORDER BY bucket
    '''

    samples, events, hist_rows, queue_rows, slot_rows = (
        await asyncio.gather(

            bounded_monitor_query(
                influx, samples_sql, site, w['from'], w['to'],
                ('bucket',),
                {'p50': 'last', 'p95': 'last', 'p99': 'last',
                 'thpt': 'avg', 'jitter': 'avg', 'max_latency': 'max',
                 'pkts': 'sum', 'lost': 'sum', 'misses': 'sum',
                 'state': 'max'}
            ),

            request.app.state.pg_pool.fetch('''
                SELECT
                    event_id,
                    ts,
                    type,
                    entity_type

                FROM event

                WHERE site_id=$1

                    AND ts >= to_timestamp(
                        $2::double precision/1000
                    )

                    AND ts < to_timestamp(
                        $3::double precision/1000
                    )

                    AND (
                        (entity_type='flow' AND entity_id=$4)
                        OR
                        (entity_type='client' AND entity_id=$5)
                        OR
                        (entity_type='ap' AND entity_id=$6)
                        OR
                        entity_type='controller'
                    )

                    AND type IN (
                        'roam',
                        'alert_raised',
                        'schedule_recomputed',
                        'agent_disconnected'
                    )

                ORDER BY ts
                LIMIT 600

            ''',
                site,
                w['from'],
                w['to'],
                flow_id,
                f['mac_text'],
                row['apId']
            ),

            bounded_monitor_query(
                influx, hist_sql, site, w['from'], w['to'],
                ('le_ms',), {'n': 'sum', 'samples': 'sum'}
            ),

            bounded_monitor_query(
                influx, queue_sql, site, w['from'], w['to'],
                ('bucket',), {'depth': 'last', 'drops': 'avg'}
            ) if engineering else no_rows(),

            bounded_monitor_query(
                influx, slot_sql, site, w['from'], w['to'],
                ('bucket',), {'alloc': 'avg', 'used': 'avg'}
            ) if engineering else no_rows()
        )
    )

    # Latency chart.
    latency = chart(
        samples, w, 'ms',
        [
            ('p50', 'p50', 'p50'),
            ('p95', 'p95', 'p95'),
            ('p99', 'p99', 'p99')
        ]
    )

    latency['refs'] = (
        [{
            'label': 'SLA bound',
            'value': row['bound']
        }]
        if row['bound'] is not None
        else []
    )

    latency['bands'] = [
        {
            'from': epoch(s['bucket']),
            'to': epoch(s['bucket'])+step*1000
        }
        for s in samples
        if s.get('state') == 2
    ]

    latency['markers'] = [
        {
            't': epoch(e['ts']),
            'label': e['type'].replace('_', ' '),

            'kind': {
                'roam': 'roam',
                'alert_raised': 'alert',
                'schedule_recomputed': 'schedule'
            }.get(e['type'], 'event'),

            'link': '/events?entity='+flow_id
        }
        for e in events
    ]

    # Throughput chart.
    throughput = chart(
        samples, w, 'Mbps',
        [('thpt', 'Throughput', 'thpt')]
    )

    throughput['refs'] = (
        [{
            'label': 'Minimum throughput',
            'value': row['minThpt']
        }]
        if row['minThpt'] is not None
        else []
    )

    # Calculate packet loss and deadline miss percentages.
    for s in samples:

        p = number(s.get('pkts'))
        lost = number(s.get('lost'))

        s['loss'] = (
            100*lost/p
            if p and lost is not None
            else None
        )

        s['missPct'] = (
            100*number(s['misses'])/p
            if p and s.get('misses') is not None
            else None
        )

    loss = chart(
        samples, w, '%',
        [
            ('loss', 'Loss', 'loss'),
            ('miss', 'Deadline misses', 'missPct')
        ]
    )

    # Jitter chart.
    jitter = chart(
        samples, w, 'ms',
        [('jitter', 'Jitter', 'jitter')]
    )

    jitter['refs'] = (
        [{
            'label': 'Maximum jitter',
            'value': number(f['max_jitter_ms'])
        }]
        if f['max_jitter_ms'] is not None
        else []
    )

    # Configured SLA terms.
    terms = []

    for label, val, unit, symbol in [
        ('p95', f['lat_bound_ms'], 'ms', '≤'),
        ('throughput', f['min_thpt_mbps'], 'Mbps', '≥'),
        ('loss', f['max_loss_pct'], '%', '≤'),
        ('jitter', f['max_jitter_ms'], 'ms', '≤')
    ]:

        if val is not None:
            terms.append(
                f'{label} {symbol} {number(val):g} {unit}'
            )

    summary = {
        'slaTerms': terms,
        'since': None,
        'fiveTuple': None,
        'classifier': f['classifier'],
        'managedSince': epoch(f['created_at']),
        'apChannel': None,
        'deadlineMissTotal': row['deadlineMiss'],
        'lossPct': row['lossPct']
    }

    if f['src_ip'] and f['dst_ip']:

        summary['fiveTuple'] = (
            f"{f['src_ip']}:{f['src_port']} → "
            f"{f['dst_ip']}:{f['dst_port']} "
            f"{f['proto'] or ''}"
        ).strip()

    # Histogram estimates describe only the finite covered population.
    max_latency = max(
        (float(s['max_latency']) for s in samples
         if s.get('max_latency') is not None),
        default=None
    )
    cdf = histogram_distribution(hist_rows, max_latency)

    # Keep the existing latest-reported percentile chart contract.
    latency['aggregation'] = 'latest-reported-percentile-per-bucket'
    throughput['aggregation'] = 'observed-sample-mean'
    jitter['definition'] = 'reported-p95-minus-p50'
    loss['deadlineMissDefinition'] = 'late-departures-plus-lost-arrivals'

    data = {
        'row': row,
        'summary': summary,
        'latency': latency,
        'throughput': throughput,

        'cdf': {
            **cdf,
            'bound': row['bound']
        },

        'loss': loss,
        'jitter': jitter
    }

    # Engineering-only scheduling and queue charts.
    if engineering:

        data.update({
            'queue': chart(
                queue_rows, w, 'packets',
                [('depth', 'Depth', 'depth')]
            ),

            'drops': chart(
                queue_rows, w, 'drops/s',
                [('drops', 'Drops', 'drops')]
            ),

            'slots': chart(
                slot_rows, w, 'slots',
                [
                    ('alloc', 'Allocated', 'alloc'),
                    ('used', 'Used', 'used')
                ]
            )
        })

    return envelope(meta, data)


# === routes/events ===
"""Site-scoped event log using BSSID and station MAC identities."""

import uuid
import json

from urllib.parse import quote

from fastapi import APIRouter, Depends, Request

from app.auth import AuthError, require_user, require_permission

pass

pass


events_router = APIRouter(
    prefix='/api/v1/adwiser',
    tags=['Monitor events']
)


GROUPS = {

    'association': 'Wi-Fi',
    'disassociation': 'Wi-Fi',
    'roam': 'Wi-Fi',
    'channel_change': 'Wi-Fi',

    'agent_connected': 'Agent',
    'agent_disconnected': 'Agent',

    'schedule_recomputed': 'Schedule',

    'alert_raised': 'Alerts',
    'alert_cleared': 'Alerts',
    'alert_acknowledged': 'Alerts',
    'alert_resolved': 'Alerts',

    'note_added': 'User actions',
    'user_signed_in': 'User actions',
    'user_changed': 'User actions',
    'role_access_changed': 'User actions',

    'ap_location_changed': 'User actions'
}


def check_event_access(permissions):

    if 'mac.full' not in permissions:

        raise AuthError(
            403,
            'FORBIDDEN',
            'Full MAC visibility is required.'
        )


def event_row(
    r,
    engineering=False,
    notes=None
):

    kind = r['entity_type']
    ident = r['entity_id']

    encoded = quote(
        ident or '',
        safe=''
    )

    link = {

        'ap': f'/aps/{encoded}',

        'client': f'/clients?client={encoded}',

        'flow': f'/flows/{encoded}',

        'controller': '/scheduler'

    }.get(kind)

    out = {

        'eventId': r['event_id'],

        'ts': epoch(r['ts']),

        'type': r['type'],

        'group': GROUPS.get(
            r['type'],
            'User actions'
        ),

        'severity': r['severity'],

        'entityType': kind,
        'entityId': ident,

        'entityName': (
            r.get('entity_name')
            or ident
        ),

        'entityLink': link,

        'message': r['message'],

        'actor': (
            r.get('actor_name')
            or r['actor']
        )
    }

    if engineering:

        details = r['details']

        if isinstance(details, str):

            details = json.loads(details)

        out['details'] = details

        out['notes'] = notes or []

    return out


# ------------------------------------------------------
# Event list API
# ------------------------------------------------------

@events_router.get('/events')
async def list_events(
    request: Request,
    user=Depends(require_user)
):

    site, meta = await scope(
        request, user
    )

    check_event_access(meta['permissions'])

    p = request.query_params

    w = meta['window']

    db = request.app.state.pg_pool

    # --------------------------------------------------
    # Validate filters and pagination
    # --------------------------------------------------

    try:

        page = int(
            p.get('page', '1')
        )

        size = int(
            p.get('pageSize', '100')
        )

        if (
            page < 1
            or not 1 <= size <= 5000
            or (page-1)*size > 9223372036854775807
        ):
            raise ValueError

        q = p.get('q', '')

        if len(q) > 100:
            raise ValueError

        narrow_from = int(
            p.get(
                'narrowFrom',
                w['from']
            )
        )

        narrow_to = int(
            p.get(
                'narrowTo',
                w['to']
            )
        )

        if not (
            w['from']
            <= narrow_from
            < narrow_to
            <= w['to']
        ):
            raise ValueError

        severity = p.get('severity')

        if (
            severity
            and severity not in (
                'info',
                'warning',
                'critical'
            )
        ):
            raise ValueError

        types = [

            t

            for t in p.get(
                'types', ''
            ).split(',')

            if t
        ]

        if any(
            t not in GROUPS
            for t in types
        ):
            raise ValueError

    except ValueError:

        raise AuthError(
            400,
            'INVALID_REQUEST',
            'Invalid event filter.'
        )

    # --------------------------------------------------
    # Construct SQL filters
    # --------------------------------------------------

    entity = p.get('entity')

    clauses = [

        'e.site_id=$1',

        '''
        e.ts >= to_timestamp(
            $2::double precision/1000
        )
        ''',

        '''
        e.ts < to_timestamp(
            $3::double precision/1000
        )
        '''
    ]

    args = [
        site,
        narrow_from,
        narrow_to
    ]

    if types:

        args.append(types)

        clauses.append(
            f'e.type=ANY(${len(args)}::text[])'
        )

    if severity:

        args.append(severity)

        clauses.append(
            f'e.severity=${len(args)}'
        )

    if entity:

        args.append(entity)

        clauses.append(
            f'e.entity_id=${len(args)}'
        )

    if q:

        args.append(
            '%'+q+'%'
        )

        index = len(args)

        clauses.append(f'''

            (
                e.message ILIKE ${index}

                OR e.entity_id ILIKE ${index}

                OR a.bssid::text ILIKE ${index}

                OR f.name ILIKE ${index}

                OR c.hostname ILIKE ${index}

                OR c.label ILIKE ${index}
            )

        ''')

    # --------------------------------------------------
    # Join entities using new identities
    # --------------------------------------------------

    joins = '''

        LEFT JOIN ap a

            ON e.entity_type='ap'

            AND a.site_id=e.site_id

            AND a.bssid::text=e.entity_id


        LEFT JOIN flow f

            ON e.entity_type='flow'

            AND f.site_id=e.site_id

            AND f.flow_id=e.entity_id


        LEFT JOIN client c

            ON e.entity_type='client'

            AND c.site_id=e.site_id

            AND c.mac::text=e.entity_id
    '''

    where = ' AND '.join(clauses)

    # Determine the total number of matching events.
    total = await db.fetchval(f'''

        SELECT count(*)

        FROM event e

        {joins}

        WHERE {where}

    ''', *args)

    args.extend([
        size,
        (page-1)*size
    ])

    # Retrieve one page of matching events.
    rows = await db.fetch(f'''

        SELECT

            e.*,

            COALESCE(
                a.bssid::text,
                f.name,
                c.hostname,
                c.label
            ) AS entity_name,

            u.name AS actor_name

        FROM event e

        {joins}

        LEFT JOIN app_user u
            ON e.actor=u.user_id

        WHERE {where}

        ORDER BY
            e.ts DESC,
            e.event_id DESC

        LIMIT ${len(args)-1}

        OFFSET ${len(args)}

    ''', *args)

    # --------------------------------------------------
    # Retrieve event notes
    # --------------------------------------------------

    note_map = {}

    engineering = (
        'details.engineering'
        in meta['permissions']
    )

    if engineering and rows:

        ids = [
            r['event_id']
            for r in rows
        ]

        note_rows = await db.fetch('''

            SELECT

                n.event_id,
                n.note_id,
                n.ts,
                n.text,
                u.name

            FROM event_note n

            JOIN app_user u
                ON u.user_id=n.user_id

            WHERE n.event_id=ANY($1::text[])

            ORDER BY n.ts

        ''', ids)

        for note in note_rows:

            note_map.setdefault(
                note['event_id'],
                []
            ).append({

                'noteId': note['note_id'],

                'user': note['name'],

                'ts': epoch(note['ts']),

                'text': note['text']
            })

    # --------------------------------------------------
    # Construct event volume chart
    # --------------------------------------------------

    step = 60000

    while (
        w['to']-w['from']
    )/step > 599:

        step *= 2

    start = (
        w['from']//step*step
    )

    n = (
        w['to']-start+step-1
    )//step

    groups = [

        'Wi-Fi',
        'Agent',
        'Schedule',
        'Alerts',
        'User actions'
    ]

    counts = [
        [0]*n
        for _ in groups
    ]

    volume = await db.fetch('''

        SELECT

            floor(
                extract(epoch FROM ts)
                *1000
                /$4::double precision
            )::bigint AS bin,

            type,

            count(*) AS n

        FROM event

        WHERE site_id=$1

            AND ts >= to_timestamp(
                $2::double precision/1000
            )

            AND ts < to_timestamp(
                $3::double precision/1000
            )

        GROUP BY bin, type

    ''',

        site,
        w['from'],
        w['to'],
        step
    )

    for e in volume:

        idx = (
            e['bin']-start//step
        )

        group = GROUPS.get(
            e['type'],
            'User actions'
        )

        if 0 <= idx < n:

            counts[
                groups.index(group)
            ][idx] += e['n']

    # --------------------------------------------------
    # Retrieve entities for frontend filters
    # --------------------------------------------------

    ap_rows = await db.fetch('''

        SELECT bssid::text AS bssid

        FROM ap

        WHERE site_id=$1

        ORDER BY bssid

    ''', site)

    entities = [

        {
            'id': r['bssid'],

            'name': r['bssid'],

            'type': 'ap'
        }

        for r in ap_rows
    ]

    flow_rows = await db.fetch('''

        SELECT
            flow_id,
            name

        FROM flow

        WHERE site_id=$1

        ORDER BY flow_id

    ''', site)

    entities += [

        {
            'id': r['flow_id'],

            'name': r['name'],

            'type': 'flow'
        }

        for r in flow_rows
    ]

    client_rows = await db.fetch('''

        SELECT

            mac::text AS mac,

            COALESCE(
                hostname,
                label,
                mac::text
            ) AS name

        FROM client

        WHERE site_id=$1

        ORDER BY mac

    ''', site)

    entities += [

        {
            'id': r['mac'],

            'name': r['name'],

            'type': 'client'
        }

        for r in client_rows
    ]

    entities.append({

        'id': site,

        'name': 'Controller',

        'type': 'controller'
    })

    # --------------------------------------------------
    # Construct response
    # --------------------------------------------------

    data = {

        'volume': {

            'start': start,

            'stepMs': step,

            'groups': groups,

            'counts': counts
        },

        'rows': [

            event_row(

                dict(r),

                engineering,

                note_map.get(
                    r['event_id']
                )
            )

            for r in rows
        ],

        'total': total,

        'page': page,

        'pageSize': size,

        'types': list(GROUPS),

        'entities': entities
    }

    return envelope(meta, data)


# ------------------------------------------------------
# Add a note to an event
# ------------------------------------------------------

@events_router.post('/events/{event_id}/notes')
async def add_note(

    event_id: str,

    request: Request,

    user=Depends(
        require_permission('notes.add')
    )
):

    body = await json_body(
        request,
        note=True
    )

    site, meta = await scope(
        request,
        user
    )

    check_event_access(
        meta['permissions']
    )

    db = request.app.state.pg_pool

    async with db.acquire() as conn:

        async with conn.transaction():

            row = await conn.fetchrow('''

                SELECT *

                FROM event

                WHERE event_id=$1

                    AND site_id=$2

                FOR UPDATE

            ''', event_id, site)

            if row is None:

                raise AuthError(
                    404,
                    'NOT_FOUND',
                    'Event not found.'
                )

            note_id = (
                'en-'+uuid.uuid4().hex
            )

            # Save the note.
            await conn.execute('''

                INSERT INTO event_note (

                    note_id,
                    event_id,
                    user_id,
                    text
                )

                VALUES ($1,$2,$3,$4)

            ''',

                note_id,

                event_id,

                user['user_id'],

                body['text']
            )

            # Record the action in the event log.
            await conn.execute('''

                INSERT INTO event (

                    event_id,
                    site_id,
                    type,
                    entity_type,
                    entity_id,
                    message,
                    actor,
                    details
                )

                VALUES (

                    $1,
                    $2,
                    'note_added',
                    $3,
                    $4,
                    $5,
                    $6,
                    $7::jsonb
                )

            ''',

                'evt-'+uuid.uuid4().hex,

                site,

                row['entity_type'],

                row['entity_id'],

                'Event note added',

                user['user_id'],

                json.dumps({
                    'event_id': event_id
                })
            )

    engineering = (
        'details.engineering'
        in meta['permissions']
    )

    notes = []

    if engineering:

        notes = await db.fetch('''

            SELECT

                n.note_id,
                n.ts,
                n.text,
                u.name

            FROM event_note n

            JOIN app_user u
                ON u.user_id=n.user_id

            WHERE n.event_id=$1

            ORDER BY n.ts

        ''', event_id)

    out = event_row(

        dict(row),

        engineering,

        [

            {
                'noteId': n['note_id'],

                'user': n['name'],

                'ts': epoch(n['ts']),

                'text': n['text']
            }

            for n in notes
        ]
    )

    return envelope(meta, out)


# === routes/alerts ===
"""Alert list, details and transactional state changes."""

import json
import uuid

from fastapi import APIRouter, Depends, Request

from app.auth import AuthError, require_user, require_permission

pass

pass

pass
from app.workers import SUPPORTED
from app.db import query_influx


alerts_router = APIRouter(
    prefix='/api/v1/adwiser',
    tags=['Monitor alerts']
)


SELECT = '''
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
'''


def check_alert_access(permissions):

    if 'mac.full' not in permissions:

        raise AuthError(
            403,
            'FORBIDDEN',
            'Full MAC visibility is required.'
        )


async def drawer(
    db,
    site,
    alert_id,
    permissions,
    influx=None
):

    check_alert_access(permissions)

    # Retrieve the selected alert.
    a = await db.fetchrow(

        SELECT+'''
            WHERE a.site_id=$1
                AND a.alert_id=$2
        ''',

        site,
        alert_id
    )

    if a is None:

        raise AuthError(
            404,
            'NOT_FOUND',
            'Alert not found.'
        )

    # Retrieve the rule responsible for the alert.
    rule = (

        await db.fetchrow(
            'SELECT * FROM alert_rule WHERE rule_id=$1',
            a['rule_id']
        )

        if a['rule_id']
        else None
    )

    # Retrieve events related to the affected entity.
    events = await db.fetch('''
        SELECT e.*

        FROM event e

        WHERE e.site_id=$1
            AND e.entity_type=$2
            AND e.entity_id=$3

            AND e.ts BETWEEN

                $4::timestamptz - interval '30 minutes'

                AND

                $4::timestamptz + interval '30 minutes'

        ORDER BY e.ts DESC

        LIMIT 12

    ''',

        site,
        a['entity_type'],
        a['entity_id'],
        a['started_at']
    )

    # Retrieve other active alerts on the same entity.
    related = await db.fetch(

        SELECT+'''
            WHERE a.site_id=$1
                AND a.entity_type=$2
                AND a.entity_id=$3
                AND a.ended_at IS NULL
                AND a.status<>'resolved'
                AND a.alert_id<>$4

            ORDER BY a.started_at DESC
        ''',

        site,
        a['entity_type'],
        a['entity_id'],
        alert_id
    )

    # Retrieve notes added by users.
    notes = await db.fetch('''
        SELECT
            n.note_id,
            n.ts,
            n.text,
            u.name

        FROM alert_note n

        JOIN app_user u
            ON n.user_id=u.user_id

        WHERE n.alert_id=$1

        ORDER BY n.ts

    ''', alert_id)

    # Retrieve the complete recorded alert lifecycle.
    lifecycle = await db.fetch('''
        SELECT ts, message, type

        FROM event

        WHERE site_id=$1
            AND details->>'alert_id'=$2

            AND type IN (
                'alert_raised',
                'alert_cleared',
                'alert_acknowledged',
                'alert_resolved',
                'note_added'
            )

        ORDER BY ts, event_id

    ''', site, alert_id)

    history = [

        {
            'ts': epoch(e['ts']),
            'text': e['message']
        }

        for e in lifecycle
    ]

    if not history:

        history.append({
            'ts': epoch(a['started_at']),
            'text': 'Raised'
        })

    # Construct alert rule description.
    rule_text = (

        (
            f"{rule['name']}: "
            f"{rule['metric']} "
            f"{rule['operator']} "
            f"{rule['threshold']} "
            f"for {rule['duration_s']} s"
        )

        if rule

        else (
            a['detector']
            or 'Rule unavailable'
        )
    )

    # Retrieve metric chart around the alert occurrence.
    metric_chart = None

    spec = (
        SUPPORTED.get(rule['metric'])
        if rule else None
    )

    if influx is not None and spec:

        table, entity, field = spec

        end = min(
            now_ms(),
            epoch(a['started_at'])+900000
        )

        start = (
            epoch(a['started_at'])-900000
        )

        window = {
            'from': start,
            'to': end,
            'bucketS': 5
        }

        where = (

            predicate(site, start, end)

            + ' AND '

            + entity

            + '='

            + literal(a['entity_id'])
        )

        try:

            samples = await query_influx(influx, f'''
                SELECT

                    date_bin(
                        INTERVAL '5 seconds',
                        time
                    ) AS bucket,

                    avg({field}) AS value

                FROM {table}

                WHERE {where}
                    AND {field} IS NOT NULL

                GROUP BY bucket

                ORDER BY bucket
            ''')

            metric_chart = chart(

                samples,
                window,
                '',

                [
                    (
                        'metric',
                        rule['name'],
                        'value'
                    )
                ]
            )

            metric_chart['refs'] = (

                [{
                    'label': 'Threshold',
                    'value': float(rule['threshold'])
                }]

                if rule['threshold'] is not None

                else []
            )

            metric_chart['bands'] = [{

                'from': epoch(
                    a['started_at']
                ),

                'to': min(

                    epoch(a['ended_at'])
                    or end,

                    end
                )
            }]

        except Exception:

            metric_chart = None

    engineering = (
        'details.engineering' in permissions
    )

    context = a['context']

    if isinstance(context, str):

        context = json.loads(context)

    return {

        'alert': alert_view(a),

        'ruleText': rule_text,

        'context': (
            context if engineering else {}
        ),

        'metric': metric_chart,

        'related': {

            'events': [
                event_row(dict(e), engineering)
                for e in events
            ],

            'alerts': [
                alert_view(r)
                for r in related
            ]
        },

        'history': history,

        'notes': [

            {
                'noteId': n['note_id'],
                'user': n['name'],
                'ts': epoch(n['ts']),
                'text': n['text']
            }

            for n in notes
        ],

        'can': {

            'acknowledge': (
                'alerts.acknowledge' in permissions
                and a['status'] == 'open'
            ),

            'resolve': (
                'alerts.resolve' in permissions
                and a['status'] != 'resolved'
            ),

            'note': (
                'notes.add' in permissions
            )
        }
    }


# ------------------------------------------------------
# Alert list API
# ------------------------------------------------------

@alerts_router.get('/alerts')
async def alerts(
    request: Request,
    user=Depends(require_user)
):

    site, meta = await scope(
        request, user
    )

    check_alert_access(meta['permissions'])

    db = request.app.state.pg_pool

    rows = await db.fetch(

        SELECT+'''
            WHERE a.site_id=$1

            ORDER BY
                a.started_at DESC,
                a.alert_id DESC
        ''',

        site
    )

    counts = {

        'open': 0,
        'acknowledged': 0,
        'resolved': 0,
        'active': 0,
        'cleared': 0
    }

    for r in rows:

        counts[r['status']] += 1

        if (
            r['ended_at'] is None
            and r['status'] != 'resolved'
        ):

            counts['active'] += 1

        elif (
            r['ended_at'] is not None
            and r['status'] != 'resolved'
        ):

            counts['cleared'] += 1

    return envelope(meta, {

        'rows': [
            alert_view(r)
            for r in rows
        ],

        'counts': counts
    })


# ------------------------------------------------------
# Individual alert details API
# ------------------------------------------------------

@alerts_router.get('/alerts/{alert_id}')
async def alert_detail(
    alert_id: str,
    request: Request,
    user=Depends(require_user)
):

    site, meta = await scope(
        request, user
    )

    check_alert_access(meta['permissions'])

    return envelope(

        meta,

        await drawer(

            request.app.state.pg_pool,

            site,

            alert_id,

            meta['permissions'],

            request.app.state.influx_client
        )
    )


# ------------------------------------------------------
# Alert acknowledgement, resolution and notes
# ------------------------------------------------------

async def change(
    alert_id,
    request,
    user,
    action
):

    body = await json_body(
        request,
        note=action == 'notes'
    )

    site, meta = await scope(
        request, user
    )

    check_alert_access(meta['permissions'])

    db = request.app.state.pg_pool

    async with db.acquire() as conn:

        async with conn.transaction():

            a = await conn.fetchrow('''
                SELECT *

                FROM alert

                WHERE alert_id=$1
                    AND site_id=$2

                FOR UPDATE

            ''', alert_id, site)

            if a is None:

                raise AuthError(
                    404,
                    'NOT_FOUND',
                    'Alert not found.'
                )

            if action == 'ack':

                if a['status'] != 'open':

                    raise AuthError(
                        409,
                        'CONFLICT',
                        'Alert is not open.'
                    )

                await conn.execute('''
                    UPDATE alert

                    SET
                        status='acknowledged',
                        acked_by=$1,
                        acked_at=now()

                    WHERE alert_id=$2

                ''', user['user_id'], alert_id)

                event_type = 'alert_acknowledged'
                message = 'Alert acknowledged'

            elif action == 'resolve':

                if a['status'] == 'resolved':

                    raise AuthError(
                        409,
                        'CONFLICT',
                        'Alert is already resolved.'
                    )

                await conn.execute('''
                    UPDATE alert

                    SET

                        status='resolved',

                        resolved_by=$1,
                        resolved_at=now(),

                        ended_at=COALESCE(
                            ended_at,
                            now()
                        )

                    WHERE alert_id=$2

                ''', user['user_id'], alert_id)

                event_type = 'alert_resolved'
                message = 'Alert resolved'

            else:

                await conn.execute('''
                    INSERT INTO alert_note (
                        note_id,
                        alert_id,
                        user_id,
                        text
                    )

                    VALUES ($1,$2,$3,$4)

                ''',

                    'an-'+uuid.uuid4().hex,

                    alert_id,

                    user['user_id'],

                    body['text']
                )

                event_type = 'note_added'
                message = 'Alert note added'

            # Record the change in the audit log.
            await conn.execute('''
                INSERT INTO event (

                    event_id,
                    site_id,
                    type,
                    severity,
                    entity_type,
                    entity_id,
                    message,
                    actor,
                    details
                )

                VALUES (
                    $1,$2,$3,$4,$5,
                    $6,$7,$8,$9::jsonb
                )

            ''',

                'evt-'+uuid.uuid4().hex,

                site,

                event_type,

                a['severity'],

                a['entity_type'],

                a['entity_id'],

                message,

                user['user_id'],

                json.dumps({
                    'alert_id': alert_id
                })
            )

    site, meta = await scope(
        request, user
    )

    return envelope(

        meta,

        await drawer(

            db,

            site,

            alert_id,

            meta['permissions'],

            request.app.state.influx_client
        )
    )


@alerts_router.post('/alerts/{alert_id}/ack')
async def ack(
    alert_id: str,
    request: Request,
    user=Depends(
        require_permission('alerts.acknowledge')
    )
):

    return await change(
        alert_id,
        request,
        user,
        'ack'
    )


@alerts_router.post('/alerts/{alert_id}/resolve')
async def resolve(
    alert_id: str,
    request: Request,
    user=Depends(
        require_permission('alerts.resolve')
    )
):

    return await change(
        alert_id,
        request,
        user,
        'resolve'
    )


@alerts_router.post('/alerts/{alert_id}/notes')
async def add_alert_note(
    alert_id: str,
    request: Request,
    user=Depends(
        require_permission('notes.add')
    )
):

    return await change(
        alert_id,
        request,
        user,
        'notes'
    )


# === routes/scheduler ===
"""Scheduler dashboard with independent BSSID allocations."""

import json

from fastapi import APIRouter, Depends, Request

from app.db import query_influx
from app.auth import AuthError, require_permission

pass

pass
pass


scheduler_router = APIRouter(
    prefix='/api/v1/adwiser',
    tags=['Monitor scheduler']
)



async def fetch_schedule_metadata(
    influx, site, limit=100, version=None, run_id=None
):
    from datetime import datetime, timezone, timedelta
    from app.db import InfluxQueryError, influx_time_filter

    upper = datetime.now(timezone.utc)
    earliest = upper - timedelta(days=7)
    span = timedelta(minutes=30)

    columns = (
        "time,run_id,schedule_ver,trigger,"
        "superframe_us,slot_us,total_slots,"
        "n_aps,n_flows,alloc_pct,used_pct"
    )

    filters = f"site_id={literal(site)}"

    if version is not None:
        filters += f" AND schedule_ver={version}"

    if run_id is not None:
        filters += f" AND run_id={literal(run_id)}"

    records = {}

    for _ in range(256):

        if upper <= earliest or len(records) >= limit:
            return list(records.values())[:limit]

        lower = max(earliest, upper - span)

        for attempt in range(25):

            where = (
                f"{filters} AND "
                f"{influx_time_filter(lower, upper)}"
            )

            sql = f"""
                SELECT {columns}
                FROM (
                    SELECT {columns},
                        ROW_NUMBER() OVER (
                            PARTITION BY run_id, schedule_ver
                            ORDER BY time DESC
                        ) AS rn
                    FROM schedule_snapshot
                    WHERE {where}
                ) AS ranked
                WHERE rn=1
                ORDER BY time DESC, run_id DESC,
                         schedule_ver DESC
                LIMIT {limit}
            """

            try:
                rows = await query_influx(influx, sql)
                break

            except InfluxQueryError as exc:

                if (
                    not exc.file_limit
                    or upper - lower <= timedelta(milliseconds=1)
                ):
                    raise

                lower = upper - (upper - lower) / 2

        else:
            raise RuntimeError(
                "Schedule query split limit exceeded"
            )

        for row in rows:

            key = (
                row['run_id'],
                row['schedule_ver']
            )

            if key not in records:

                row['computed_at'] = row['time']
                records[key] = row

        span = min(
            (upper - lower) * 2,
            timedelta(hours=6)
        )

        upper = lower

    if upper <= earliest or len(records) >= limit:
        return list(records.values())[:limit]

    raise AuthError(
        503,
        'INTERNAL_ERROR',
        'Schedule history query budget exceeded.'
    )


async def fetch_schedule_allocations(influx, site, selected):

    from app.db import influx_time, parse_timestamp
    from app.workers import validate_snapshot

    timestamp = influx_time(
        parse_timestamp(selected['time'])
    )

    rows = await query_influx(influx, f"""
        SELECT *
        FROM schedule_snapshot
        WHERE site_id={literal(site)}
          AND run_id={literal(selected['run_id'])}
          AND schedule_ver={int(selected['schedule_ver'])}
          AND time={timestamp}
        LIMIT 1
    """)

    if not rows:
        raise AuthError(
            404,
            'NOT_FOUND',
            'Schedule snapshot is no longer available.'
        )

    return validate_snapshot(rows[0])


@scheduler_router.get('/scheduler')
async def scheduler(
    request: Request,
    user=Depends(require_permission('scheduler.view'))
):

    site, meta = await scope(request, user)

    if 'mac.full' not in meta['permissions']:
        raise AuthError(
            403, 'FORBIDDEN',
            'Full MAC visibility is required.'
        )

    db = request.app.state.pg_pool
    influx = request.app.state.influx_client

    p = request.query_params
    w = meta['window']

    where = predicate(
        site, w['from'], w['to']
    )

    step = w['bucketS']


    # Read schedule metadata directly from InfluxDB.
    versions = await fetch_schedule_metadata(
        influx, site
    )

    selected = versions[0] if versions else None

    if 'version' in p:

        try:
            ver = int(p['version'])

            if not 0 <= ver <= 9223372036854775807:
                raise ValueError

        except ValueError:
            raise AuthError(
                400, 'INVALID_REQUEST',
                'Invalid schedule version.'
            )

        selected = next(
            (
                v for v in versions
                if v['schedule_ver'] == ver
                and (
                    'runId' not in p
                    or v['run_id'] == p['runId']
                )
            ),
            None
        )

        if selected is None:

            matches = await fetch_schedule_metadata(
                influx,
                site,
                limit=1,
                version=ver,
                run_id=p.get('runId')
            )

            selected = matches[0] if matches else None

        if selected is None:
            raise AuthError(
                404, 'NOT_FOUND',
                'Schedule version not found.'
            )

    if selected is not None:

        selected = dict(selected)

        selected['allocations'] = (
            await fetch_schedule_allocations(
                influx, site, selected
            )
        )

    # Retrieve scheduling performance.
    stats_sql = f'''
        SELECT

            date_bin(
                INTERVAL '{step} seconds', time
            ) AS bucket,

            avg(alloc_pct) AS alloc,
            count(alloc_pct) AS _n_alloc,
            avg(used_pct) AS used,
            count(used_pct) AS _n_used,
            sum(admission_rejects) AS rejects,

            max(compute_us_p99) AS compute,
            max(overruns) AS overruns,

            last_value(
                schedule_ver ORDER BY time
            ) AS ver

        FROM sched_stats

        WHERE {where}

        GROUP BY bucket
        ORDER BY bucket
    '''

    stats = await bounded_monitor_query(
        influx, stats_sql, site, w['from'], w['to'],
        ('bucket',),
        {'alloc': 'avg', 'used': 'avg', 'rejects': 'sum',
         'compute': 'max', 'overruns': 'max', 'ver': 'last'}
    )

    latest = stats[-1] if stats else {}

    # Retrieve controller queue metrics.
    queues_sql = f'''
        SELECT
            flow_id,

            last_value(
                bssid ORDER BY time
            ) AS bssid,

            last_value(
                depth_pkts ORDER BY time
            ) AS depth_pkts,

            last_value(
                depth_bytes ORDER BY time
            ) AS depth_bytes,

            last_value(
                sojourn_p95_us ORDER BY time
            ) AS sojourn_us,

            last_value(
                drops_ps ORDER BY time
            ) AS drops_ps,

            sum(deadline_drops) AS deadline_drops,

            avg(enq_pps) AS enq_pps,
            count(enq_pps) AS _n_enq_pps,
            avg(deq_pps) AS deq_pps,
            count(deq_pps) AS _n_deq_pps

        FROM ctrl_queue

        WHERE {where}

        GROUP BY flow_id
    '''

    queues = await bounded_monitor_query(
        influx, queues_sql, site, w['from'], w['to'],
        ('flow_id',),
        {'bssid': 'last', 'depth_pkts': 'last', 'depth_bytes': 'last',
         'sojourn_us': 'last', 'drops_ps': 'last',
         'deadline_drops': 'sum', 'enq_pps': 'avg', 'deq_pps': 'avg'}
    )

    # Retrieve flow names and SLA classes.
    names = {

        r['flow_id']: r

        for r in await db.fetch('''
            SELECT
                f.flow_id,
                f.name,
                s.name AS cls

            FROM flow f

            LEFT JOIN sla_class s
                ON s.sla_class_id=f.sla_class_id

            WHERE f.site_id=$1
        ''', site)
    }

    # AP identity is now the BSSID.
    aps = {

        r['bssid']: r['bssid']

        for r in await db.fetch('''
            SELECT bssid::text AS bssid
            FROM ap
            WHERE site_id=$1
                AND retired_at IS NULL
            ORDER BY bssid
        ''', site)
    }

    now = now_ms()

    agents = await query_influx(influx, f'''
        SELECT
            bssid,
            max(time) AS seen,

            last_value(
                heartbeat_ok ORDER BY time
            ) AS heartbeat_ok

        FROM ap_ingestion

        WHERE {predicate(site, now-5000, now)}

        GROUP BY bssid
    ''')

    radio = await query_influx(
        influx,
        radio_query(
            predicate(site, now-10000, now)
        )
    )

    radio_by_bssid = {
        r['bssid']: r
        for r in radio
    }

    agents_by_bssid = {
        r['bssid']: r
        for r in agents
    }

    operational = {}

    for bssid in aps:

        agent = agents_by_bssid.get(bssid, {})
        sample = radio_by_bssid.get(bssid, {})

        radio_seen = epoch(sample.get('time'))
        agent_seen = epoch(agent.get('seen'))

        fresh_radio = (
            radio_seen is not None
            and 0 <= now-radio_seen <= 3000
        )

        fresh_agent = (
            agent_seen is not None
            and 0 <= now-agent_seen <= 3000
            and agent.get('heartbeat_ok') is True
        )

        if fresh_radio and sample.get('oper_up') is False:
            operational[bssid] = 'Offline'

        elif (
            fresh_radio
            and fresh_agent
            and sample.get('oper_up') is True
        ):
            operational[bssid] = 'Online'

        else:
            operational[bssid] = 'Unknown'

    # Construct queue table.
    qrows = [

        {
            'flowId': q['flow_id'],

            'flow': names.get(
                q['flow_id'], {}
            ).get('name', q['flow_id']),

            'ap': q.get('bssid'),
            'bssid': q.get('bssid'),

            'depthPkts': number(q.get('depth_pkts')),
            'depthBytes': number(q.get('depth_bytes')),
            'sojournUs': number(q.get('sojourn_us')),
            'dropsPs': number(q.get('drops_ps')),
            'deadlineDrops': number(q.get('deadline_drops')),
            'enqPps': number(q.get('enq_pps')),
            'deqPps': number(q.get('deq_pps'))
        }

        for q in queues
    ]

    # Retrieve ACK feedback independently for each BSSID.
    ack_sql = f'''
        SELECT
            bssid,
            avg(lat_p95_ms) AS p95,
            count(lat_p95_ms) AS _n_p95

        FROM ack_fb

        WHERE {where}

        GROUP BY bssid
    '''

    ack = await bounded_monitor_query(
        influx, ack_sql, site, w['from'], w['to'],
        ('bssid',), {'p95': 'avg'}
    )

    # Controller host performance.
    host_rows = await query_influx(influx, f'''
        SELECT

            max(rt_lat_max_us) AS rt,
            max(cpu_iso_pct) AS cpu,
            avg(nic_rx_drops_ps) AS nic,
            min(disk_free_gb) AS disk

        FROM ctrl_host

        WHERE {where}
    ''')

    host_row = host_rows[0] if host_rows else {}

    ingestion_rows = await query_influx(influx, f'''
        SELECT

            last_value(
                ingest_msgs_ps ORDER BY time
            ) AS msgs,

            last_value(
                ingest_lag_p95_ms ORDER BY time
            ) AS lag,

            last_value(
                influx_write_p95_ms ORDER BY time
            ) AS write

        FROM ctrl_ingestion

        WHERE {where}
    ''')

    ingestion = (
        ingestion_rows[0]
        if ingestion_rows else {}
    )

    # Graph the three largest observed queues.
    top = sorted(
        qrows,
        key=lambda q: q['depthPkts'] or 0,
        reverse=True
    )[:3]

    queue_chart = chart(
        [],
        w,
        'packets',
        [
            (q['flowId'], q['flow'], q['flowId'])
            for q in top
        ]
    )

    if top:

        ids = ','.join(
            literal(q['flowId']) for q in top
        )

        qseries_sql = f'''
            SELECT

                flow_id,

                date_bin(
                    INTERVAL '{step} seconds',
                    time
                ) AS bucket,

                last_value(
                    depth_pkts ORDER BY time
                ) AS depth

            FROM ctrl_queue

            WHERE {where}
                AND flow_id IN ({ids})

            GROUP BY flow_id, bucket
            ORDER BY bucket
        '''

        qseries = await bounded_monitor_query(
            influx, qseries_sql, site, w['from'], w['to'],
            ('bucket', 'flow_id'), {'depth': 'last'}
        )

        start = queue_chart['start']
        ms = queue_chart['stepMs']

        by_id = {
            s['key']: s
            for s in queue_chart['series']
        }

        for r in qseries:

            item = by_id.get(r['flow_id'])

            if item is None:
                continue

            i = (epoch(r['bucket'])-start)//ms

            if 0 <= i < len(item['values']):

                item['values'][i] = number(
                    r.get('depth')
                )

    threshold = await db.fetchval('''
        SELECT threshold
        FROM alert_rule
        WHERE rule_id='r-ack-lat'
            AND enabled IS TRUE
    ''')

    # Schedule version metadata.
    def version_view(r):

        if r is None:
            return None

        return {
            'scheduleVer': r['schedule_ver'],
            'runId': r['run_id'],
            'computedAt': epoch(r['computed_at']),
            'trigger': r['trigger'],
            'scope': site,
            'allocPct': number(r['alloc_pct']),
            'usedPct': number(r['used_pct']),

            'active': bool(
                versions
                and r['run_id'] == versions[0]['run_id']
                and r['schedule_ver'] == versions[0]['schedule_ver']
            )
        }

    allocations = (
        selected['allocations']
        if selected else []
    )

    if isinstance(allocations, str):
        allocations = json.loads(allocations)

    # Every BSSID gets its own Gantt row.
    # Include historical BSSIDs even if now retired.
    for a in allocations:

        bssid = a['bssid']

        aps.setdefault(bssid, bssid)

    slots = [

        {
            'apId': a['bssid'],
            'bssid': a['bssid'],
            'radio': a['bssid'],

            'flowId': a['flow_id'],

            'label': (
                f"{a['bssid']} · "
                f"{names.get(a['flow_id'], {}).get('name', a['flow_id'])}"
            ),

            'flow': names.get(
                a['flow_id'], {}
            ).get('name'),

            'cls': (
                a.get('sla_class')
                or names.get(
                    a['flow_id'], {}
                ).get('cls')
            ),

            'startUs': a.get('start_us'),
            'lenUs': a.get('len_us'),
            'usedSlots': a.get('slots_used')
        }

        for a in allocations
    ]

    gantt = {

        'aps': [

            {
                'apId': bssid,
                'bssid': bssid,
                'name': name,

                'online': (
                    True
                    if operational.get(bssid) == 'Online'
                    else False
                    if operational.get(bssid) == 'Offline'
                    else None
                ),

                'operationalState': operational.get(
                    bssid, 'Unknown'
                )
            }

            for bssid, name in aps.items()
        ],

        'slots': slots,

        'contentionFromUs': None,

        'superframeUs': (
            selected['superframe_us']
            if selected else None
        ),

        'slotUs': (
            selected['slot_us']
            if selected else None
        ),

        'totalSlots': (
            selected['total_slots']
            if selected else None
        ),

        'representation': 'independent-bssid',

        'representativeRadios': {
            bssid: bssid
            for bssid in aps
        },

        'classes': sorted({
            r['cls']
            for r in names.values()
            if r['cls']
        }),

        'flows': [

            {
                'flowId': fid,
                'short': fid,
                'name': r['name'],
                'cls': r['cls']
            }

            for fid, r in names.items()
        ]
    }

    rejects = sum(
        number(r.get('rejects')) or 0
        for r in stats
    )

    kpis = [

        {
            'id': 'S8-W1'+suffix,
            'label': label,

            'value': (
                str(value)
                if value is not None
                else '—'
            ),

            'context': context,
            'tone': 'neutral'
        }

        for suffix, label, value, context in [

            (
                'a',
                'Selected schedule',
                f"v{selected['schedule_ver']}"
                if selected else None,
                'InfluxDB detailed snapshot'
            ),

            (
                'b',
                'Superframe / slot',

                (
                    f"{selected['superframe_us']/1000:g} / "
                    f"{selected['slot_us']/1000:g}"
                )
                if selected else None,

                'ms'
            ),

            (
                'c',
                'Slot utilisation',
                number(latest.get('used')),
                'Used %'
            ),

            (
                'd',
                'Admission rejects',
                rejects if stats else None,
                'Selected range'
            ),

            (
                'e',
                'Schedule compute p99',

                number(latest['compute'])/1000
                if latest.get('compute') is not None
                else None,

                'ms'
            )
        ]
    ]

    def formatted(value, suffix):

        value = number(value)

        return (
            f'{value:g}{suffix}'
            if value is not None
            else 'Unavailable'
        )

    data = {

        'kpis': kpis,

        'version': version_view(selected),

        'versions': [
            version_view(r) for r in versions
        ],

        'gantt': gantt,

        'slotUtil': chart(
            stats,
            w,
            '%',
            [
                ('alloc', 'Allocated', 'alloc'),
                ('used', 'Used', 'used')
            ]
        ),

        'queueTop': queue_chart,

        'ackByAp': [

            {
                'label': a['bssid'],
                'value': number(a.get('p95')),
                'tone': 'neutral'
            }

            for a in ack
        ],

        'ackWarn': number(threshold),

        'queues': qrows,

        'host': [

            {
                'label': 'RT latency max',
                'value': formatted(
                    host_row.get('rt'), ' µs'
                )
            },

            {
                'label': 'Isolated cores CPU',
                'value': formatted(
                    host_row.get('cpu'), '%'
                )
            },

            {
                'label': 'NIC RX drops',
                'value': formatted(
                    host_row.get('nic'), '/s'
                )
            },

            {
                'label': 'Telemetry ingest',

                'value': (
                    formatted(
                        ingestion['msgs'], ' msg/s'
                    )
                    + ' · '
                    + formatted(
                        ingestion['lag'], ' ms p95'
                    )
                )
                if ingestion.get('msgs') is not None
                and ingestion.get('lag') is not None
                else 'Unavailable'
            },

            {
                'label': 'InfluxDB write latency p95',
                'value': formatted(
                    ingestion.get('write'), ' ms'
                )
            },

            {
                'label': 'Disk free',
                'value': formatted(
                    host_row.get('disk'), ' GB'
                )
            }
        ]
    }

    return envelope(meta, data)


# === routes/signal ===
"""Signal dashboard derived from schema v3 telemetry."""

import asyncio
import json
import math
import statistics
import time
import uuid

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, StreamingResponse

from app.db import query_influx
from app.auth import AuthError, require_permission
pass


signal_router = APIRouter(
    prefix='/api/v1',
    tags=['Signal dashboard']
)

RANGES = {
    '15m': (15, 60, 15),
    '1h': (12, 300, 60),
    '12h': (24, 1800, 720),
    '24h': (24, 3600, 1440),
    '7d': (28, 21600, 10080)
}

BANDS = {'2.4 GHz', '5 GHz', '6 GHz'}

SIGNAL_SAMPLE_MS = SAMPLE_MS

CACHE = {}

signal_access = require_permission('mac.full')


def output(
    data,
    warnings=None,
    stale=False,
    stale_for=None
):

    warnings = warnings or []

    meta = {
        'requestId': str(uuid.uuid4()),

        'generatedAt': datetime.now(
            timezone.utc
        ).isoformat().replace('+00:00', 'Z'),

        'stale': stale,
        'partial': bool(warnings),
        'warnings': warnings
    }

    if stale_for is not None:
        meta['staleFor'] = stale_for

    return {
        'data': data,
        'meta': meta
    }


def signal_rate(value):

    value = number(value)

    return (
        value*8/(SIGNAL_SAMPLE_MS/1000)/1_000_000
        if value is not None
        else None
    )


def mean(values):

    values = [
        v for v in values
        if v is not None
    ]

    return statistics.mean(values) if values else None


def total(values):

    values = [
        v for v in values
        if v is not None
    ]

    return sum(values) if values else None


async def filters_data(db):

    sites = await db.fetch('''
        SELECT site_id
        FROM site
        ORDER BY site_id
    ''')

    ssids = await db.fetch('''
        SELECT DISTINCT ssid
        FROM ap
        WHERE retired_at IS NULL
        ORDER BY ssid
    ''')

    return {

        'sites': [
            r['site_id']
            for r in sites
        ],

        'ssids': [
            r['ssid']
            for r in ssids
        ]
    }


async def params(request):

    p = request.query_params

    name = p.get('range', '12h')
    site = p.get('site')
    ssid = p.get('ssid')
    band = p.get('band')

    if name not in RANGES:

        raise AuthError(
            400, 'INVALID_REQUEST',
            'Invalid range.'
        )

    if band and band not in BANDS:

        raise AuthError(
            400, 'INVALID_REQUEST',
            'Invalid band.'
        )

    choices = await filters_data(
        request.app.state.pg_pool
    )

    if site is None:

        site = (
            choices['sites'][0]
            if choices['sites']
            else None
        )

    if site is None:

        raise AuthError(
            503, 'INTERNAL_ERROR',
            'No sites configured.'
        )

    if site not in choices['sites']:

        raise AuthError(
            400, 'INVALID_REQUEST',
            'Unknown site.'
        )

    if ssid and ssid not in choices['ssids']:

        raise AuthError(
            400, 'INVALID_REQUEST',
            'Unknown SSID.'
        )

    return name, site, ssid, band


def where(start, end, site, bssids=None):

    def ts(n):

        return 'TIMESTAMP '+literal(
            datetime.fromtimestamp(
                n/1000,
                timezone.utc
            ).isoformat().replace('+00:00', 'Z')
        )

    terms = [

        f'time >= {ts(start)}',
        f'time < {ts(end)}',

        'site_id='+literal(site)
    ]

    if bssids is not None:

        if not bssids:

            terms.append('1=0')

        else:

            ids = ','.join(
                literal(bssid)
                for bssid in bssids
            )

            terms.append(
                f'bssid IN ({ids})'
            )

    return ' AND '.join(terms)


def client_mac(flow_id):

    if flow_id.endswith('-uplink'):
        return flow_id[:-len('-uplink')]

    if flow_id.endswith('-downlink'):
        return flow_id[:-len('-downlink')]

    return None


def flow_summary(rows):

    grouped = {}

    for r in rows:

        mac = client_mac(r['flow_id'])

        if mac is None:
            continue

        key = (
            mac,
            r.get('bucket')
        )

        item = grouped.setdefault(
            key,
            {
                'latency_sum': 0.0,
                'latency_count': 0,
                'offered': 0,
                'lost': 0
            }
        )

        latency = number(r.get('latency'))

        n = int(r.get('latency_samples') or 0)

        if latency is not None and n:
            item['latency_sum'] += latency*n
            item['latency_count'] += n

        item['offered'] += (
            number(r.get('offered')) or 0
        )

        item['lost'] += (
            number(r.get('lost')) or 0
        )

    return {

        key: {

            'latency': (
                item['latency_sum']/item['latency_count']
                if item['latency_count'] else None
            ),

            'loss': (
                100*item['lost']/item['offered']
                if item['offered']
                else None
            )
        }

        for key, item in grouped.items()
    }


async def build(request, key):

    name, site, ssid, band = key

    db = request.app.state.pg_pool
    influx = request.app.state.influx_client

    buckets, step, minutes = RANGES[name]

    end = now_ms()
    start = end-minutes*60000

    # Retrieve BSSIDs matching current inventory filters.
    inventory = await db.fetch('''
        SELECT
            bssid::text AS bssid,
            ssid,
            band

        FROM ap

        WHERE site_id=$1
            AND retired_at IS NULL

            AND (
                $2::text IS NULL
                OR ssid=$2
            )

            AND (
                $3::text IS NULL
                OR band=$3
            )

        ORDER BY bssid
    ''', site, ssid, band)

    bssids = [
        r['bssid']
        for r in inventory
    ]

    recent = where(
        end-900000, end, site, bssids
    )

    aligned = end//(step*1000)*(step*1000)

    first = aligned-(buckets-1)*step*1000

    series_where = where(
        first, end, site, bssids
    )

    warnings = [

        'Per-client airtime, packet error rate and '
        'health score are not available.',

        'Client latency is the observation-weighted mean of '
        'reported flow p50 values, not a combined packet percentile.',

        'Throughput represents observed sample rates. '
        'Missing telemetry is not interpreted as zero traffic.',

        'Client counts represent stations observed '
        'in link telemetry, not confirmed live associations.'
    ]

    if ssid or band:

        warnings.append(
            'Historical link filtering uses current '
            'AP inventory configuration.'
        )

    # Recent client performance.
    rows = await query_influx(influx, f'''
        SELECT

            mac,

            last_value(
                bssid ORDER BY time
            ) AS bssid,

            avg(rssi_dbm) AS rssi,

            avg(tx_bytes) AS tx,
            avg(rx_bytes) AS rx,

            avg(tx_retry_pct) AS retry

        FROM sta_link

        WHERE {recent}

        GROUP BY mac
    ''')

    # Historical link time series.
    series = await query_influx(influx, f'''
        SELECT

            mac,
            bssid,

            date_bin(
                INTERVAL '{step} seconds', time
            ) AS bucket,

            avg(rssi_dbm) AS rssi,
            avg(tx_bytes) AS tx,
            avg(rx_bytes) AS rx,
            count(*) AS samples

        FROM sta_link

        WHERE {series_where}

        GROUP BY mac, bssid, bucket
        ORDER BY bucket
    ''')

    async def optional_query(sql, warning):

        try:
            return await query_influx(influx, sql)

        except Exception:
            warnings.append(warning)
            return []

    flow_rows = await optional_query(f'''
        SELECT

            flow_id,

            avg(lat_p50_ms) AS latency,
            count(lat_p50_ms) AS latency_samples,

            sum(pkts) AS offered,
            sum(lost_pkts) AS lost

        FROM flow_kpi

        WHERE {recent}

        GROUP BY flow_id

    ''', 'Flow performance is unavailable.')

    flow_series = await optional_query(f'''
        SELECT

            flow_id,

            date_bin(
                INTERVAL '{step} seconds', time
            ) AS bucket,

            avg(lat_p50_ms) AS latency,
            count(lat_p50_ms) AS latency_samples,

            sum(pkts) AS offered,
            sum(lost_pkts) AS lost

        FROM flow_kpi

        WHERE {series_where}

        GROUP BY flow_id, bucket
        ORDER BY bucket

    ''', 'Flow history is unavailable.')

    flow_metrics = flow_summary(flow_rows)
    flow_history = flow_summary(flow_series)

    # Construct client table.
    clients = []

    for r in rows:

        mac = r['mac']

        rssi = number(r.get('rssi'))

        flow = flow_metrics.get(
            (mac, None),
            {}
        )

        clients.append({

            'client': mac,

            'ap': r.get('bssid'),
            'bssid': r.get('bssid'),

            'signal': (
                'neutral' if rssi is None
                else 'good' if rssi >= -67
                else 'crit' if rssi < -75
                else 'warn'
            ),

            'rssi': rssi,

            'throughputDown': signal_rate(r.get('tx')),
            'throughputUp': signal_rate(r.get('rx')),

            'latency': flow.get('latency'),
            'packetLoss': flow.get('loss'),

            'retry': number(r.get('retry')),

            'airtime': None,
            'packetError': None,
            'utility': None
        })

    clients.sort(
        key=lambda r: (
            r['rssi'] is None,
            r['rssi'] if r['rssi'] is not None else 0
        )
    )

    # Organise historical observations.
    client_bins = {}
    ap_bins = {}

    for r in series:

        t = epoch(r['bucket'])

        i = (t-first)//(step*1000)

        if not 0 <= i < buckets:
            continue

        client_bins.setdefault(
            (r['mac'], i), []
        ).append(r)

        ap_bins.setdefault(
            (r['bssid'], i), []
        ).append(r)

    latency_bins = {}

    for (mac, bucket), item in flow_history.items():

        t = epoch(bucket)

        if t is not None:

            i = (t-first)//(step*1000)

            if 0 <= i < buckets:
                latency_bins[(mac, i)] = item['latency']

    fields = (

        'rssi',
        'throughputDown',
        'throughputUp',
        'latency',
        'airtime',
        'packetError',
        'utility'
    )

    # Weight averages by the number of observed samples
    # when a station roams between BSSIDs within a bucket.
    def weighted(records, field):

        values = [

            (
                number(r[field]),
                r['samples']
            )

            for r in records

            if r.get(field) is not None
        ]

        weight = sum(n for v, n in values)

        return (
            sum(v*n for v, n in values)/weight
            if weight else None
        )

    for c in clients[:10]:

        history = {
            f: [None]*buckets
            for f in fields
        }

        for i in range(buckets):

            records = client_bins.get(
                (c['client'], i), []
            )

            if records:

                history['rssi'][i] = weighted(
                    records, 'rssi'
                )

                history['throughputDown'][i] = signal_rate(
                    weighted(records, 'tx')
                )

                history['throughputUp'][i] = signal_rate(
                    weighted(records, 'rx')
                )

            history['latency'][i] = latency_bins.get(
                (c['client'], i)
            )

        c['series'] = history

    # AP-level queue history.
    health = await optional_query(f'''
        SELECT

            bssid,

            last_value(
                queue_backlog ORDER BY time
            ) AS queue

        FROM ap_health

        WHERE {recent}

        GROUP BY bssid

    ''', 'AP queue data is unavailable.')

    ap_history = await optional_query(f'''
        SELECT

            bssid,

            date_bin(
                INTERVAL '{step} seconds', time
            ) AS bucket,

            avg(queue_backlog) AS queue

        FROM ap_health

        WHERE {series_where}

        GROUP BY bssid, bucket
        ORDER BY bucket

    ''', 'AP queue history is unavailable.')

    health_map = {
        r['bssid']: number(r.get('queue'))
        for r in health
    }

    aps = []

    for bssid in bssids:

        members = [
            c for c in clients
            if c['ap'] == bssid
        ]

        aps.append({

            'ap': bssid,
            'bssid': bssid,

            'clients': len(members) if members else None,

            'queueBacklog': health_map.get(bssid),

            'trafficDown': total([
                c['throughputDown']
                for c in members
            ]),

            'trafficUp': total([
                c['throughputUp']
                for c in members
            ])
        })

    aps.sort(
        key=lambda a: -(a['clients'] or 0)
    )

    for a in aps[:10]:

        history = {

            'clients': [None]*buckets,

            'queueBacklog': [None]*buckets,

            'trafficDown': [None]*buckets,

            'trafficUp': [None]*buckets
        }

        for i in range(buckets):

            records = ap_bins.get(
                (a['bssid'], i),
                []
            )

            if records:

                history['clients'][i] = len({
                    r['mac']
                    for r in records
                })

                history['trafficDown'][i] = total([
                    signal_rate(r.get('tx'))
                    for r in records
                ])

                history['trafficUp'][i] = total([
                    signal_rate(r.get('rx'))
                    for r in records
                ])

        a['series'] = history

    ap_map = {
        a['bssid']: a
        for a in aps
    }

    for r in ap_history:

        a = ap_map.get(r['bssid'])

        if not a or 'series' not in a:
            continue

        i = (
            (epoch(r['bucket'])-first)
            // (step*1000)
        )

        if 0 <= i < buckets:

            a['series']['queueBacklog'][i] = number(
                r.get('queue')
            )

    # Application data has historical SSID and band tags.
    app_where = where(start, end, site)

    if ssid:
        app_where += ' AND ssid='+literal(ssid)

    if band:
        app_where += ' AND band='+literal(band)

    app_rows = await optional_query(f'''
        SELECT

            bssid,
            application,

            sum(bytes_down) AS down,
            sum(bytes_up) AS up

        FROM application_experience

        WHERE {app_where}

        GROUP BY bssid, application

    ''', 'Application load is unavailable.')

    apps = [

        {
            'ap': r['bssid'],
            'app': r['application'],

            'bytesDown': int(r['down'])
            if r.get('down') is not None
            else None,

            'bytesUp': int(r['up'])
            if r.get('up') is not None
            else None
        }

        for r in app_rows
    ]

    # Calculate dashboard KPIs.
    downs = [
        c['throughputDown']
        for c in clients
        if c['throughputDown'] is not None
    ]

    ups = [
        c['throughputUp']
        for c in clients
        if c['throughputUp'] is not None
    ]

    losses = sorted([
        c['packetLoss']
        for c in clients
        if c['packetLoss'] is not None
    ])

    retries = [
        c['retry']
        for c in clients
        if c['retry'] is not None
    ]

    high_retry = sum(
        r > 15 for r in retries
    )

    loss_p95 = (

        losses[
            max(
                0,
                math.ceil(0.95*len(losses))-1
            )
        ]

        if losses
        else None
    )

    kpis = [

        {
            'label': 'Healthy clients',
            'value': '—',
            'context': 'Health score unavailable',
            'tone': 'neutral'
        },

        {
            'label': 'High retry rate',

            'value': (
                str(high_retry)
                if retries else '—'
            ),

            'context': 'Average retry rate above 15%',

            'tone': (
                'warn' if high_retry
                else 'good' if retries
                else 'neutral'
            )
        },

        {
            'label': 'Median download',

            'value': (
                f'{statistics.median(downs):.1f}'
                if downs else '—'
            ),

            'unit': 'Mbps',
            'context': 'Recent observed clients',
            'tone': 'neutral'
        },

        {
            'label': 'Median upload',

            'value': (
                f'{statistics.median(ups):.1f}'
                if ups else '—'
            ),

            'unit': 'Mbps',
            'context': 'Recent observed clients',
            'tone': 'neutral'
        },

        {
            'label': 'Packet loss P95',

            'value': (
                f'{loss_p95:.1f}%'
                if loss_p95 is not None
                else '—'
            ),

            'context': '95th percentile of client loss rates',
            'tone': 'neutral'
        }
    ]

    return {

        'kpis': kpis,

        'breakdown': {

            'clients': clients[:50],

            'aps': aps,

            'apps': apps,

            'timeline': {

                'endsAt': end,

                'spanMinutes': (
                    (buckets-1)*step//60
                ),

                'window': name
            }
        }

    }, warnings


async def snapshot(request, key):

    now = time.monotonic()

    cached = CACHE.get(key)

    if cached and now-cached[0] < 8:

        return output(
            cached[1], cached[2]
        )

    try:

        data, warnings = await build(
            request, key
        )

        if len(CACHE) >= 32 and key not in CACHE:
            CACHE.pop(next(iter(CACHE)))

        CACHE[key] = (
            time.monotonic(),
            data,
            warnings
        )

        return output(
            data, warnings
        )

    except Exception as exc:

        if (
            cached
            and time.monotonic()-cached[0] < 300
        ):

            return output(

                cached[1],
                cached[2],

                stale=True,

                stale_for=int(
                    time.monotonic()-cached[0]
                )
            )

        raise AuthError(
            503,
            'INFLUX_UNAVAILABLE',
            'Telemetry source is unavailable.'
        ) from exc


# ------------------------------------------------------
# Signal filters API
# ------------------------------------------------------

@signal_router.get('/filters')
async def filters(
    request: Request,
    user=Depends(signal_access)
):

    data = await filters_data(
        request.app.state.pg_pool
    )

    return JSONResponse(
        data,
        headers={'Cache-Control': 'no-store'}
    )


# ------------------------------------------------------
# Signal dashboard snapshot API
# ------------------------------------------------------

@signal_router.get('/dashboard/performance')
async def performance(
    request: Request,
    user=Depends(signal_access)
):

    key = await params(request)

    return JSONResponse(

        await snapshot(request, key),

        headers={'Cache-Control': 'no-store'}
    )


# ------------------------------------------------------
# Signal dashboard SSE stream
# ------------------------------------------------------

@signal_router.get('/stream/performance')
async def performance_stream(
    request: Request,
    user=Depends(signal_access)
):

    key = await params(request)

    async def stream():

        yield (
            'retry: 5000\n\n'
            'event: config\n'
            'data: {"intervalSeconds":10}\n\n'
        )

        last_keep = time.monotonic()

        while not await request.is_disconnected():

            # Recheck authentication and permissions
            # before sending another telemetry snapshot.
            from app.auth import require_user

            try:

                current_user = await require_user(request)

                await signal_access(
                    request, current_user
                )

            except AuthError:

                yield (
                    'event: unavailable\n'
                    'data: {}\n\n'
                )

                return

            try:

                result = await snapshot(
                    request, key
                )

                yield (
                    'event: snapshot\n'
                    'data: '
                    + json.dumps(
                        result,
                        separators=(',', ':')
                    )
                    + '\n\n'
                )

            except Exception:

                yield (
                    'event: unavailable\n'
                    'data: {}\n\n'
                )

            for _ in range(10):

                await asyncio.sleep(1)

                if await request.is_disconnected():
                    return

                if time.monotonic()-last_keep >= 15:

                    yield ': keep-alive\n\n'

                    last_keep = time.monotonic()

    return StreamingResponse(

        stream(),

        media_type='text/event-stream',

        headers={
            'Cache-Control': 'no-store',
            'X-Accel-Buffering': 'no'
        }
    )



@ap_detail_router.get('/physical-aps/{base_mac}')
async def physical_ap_detail(
    base_mac: str,
    request: Request,
    user=Depends(require_user)
):
    base_mac = base_mac.lower()

    if not re.fullmatch(
        r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}',
        base_mac
    ):
        raise AuthError(
            400, 'INVALID_REQUEST', 'Invalid base MAC.'
        )

    db = request.app.state.pg_pool

    site = request.query_params.get('site')

    if site is None:
        site = await db.fetchval("""
            SELECT site_id FROM site
            ORDER BY name, site_id LIMIT 1
        """)

    physical = await db.fetchrow("""
        SELECT
            p.base_mac::text AS base_mac,
            p.floor_id,
            p.x_m,
            p.y_m,
            f.name AS floor_name
        FROM physical_ap p
        LEFT JOIN floor f
            ON f.floor_id = p.floor_id
            AND f.site_id = p.site_id
        WHERE p.base_mac = $1::text::macaddr
          AND p.site_id = $2
    """, base_mac, site)

    if physical is None:
        raise AuthError(
            404, 'NOT_FOUND', 'Physical AP not found.'
        )

    members = await db.fetch("""
        SELECT bssid::text AS bssid, band, channel
        FROM ap
        WHERE base_mac = $1::text::macaddr
          AND site_id = $2
          AND retired_at IS NULL
        ORDER BY band, bssid
    """, base_mac, site)

    if not members:
        raise AuthError(
            404, 'NOT_FOUND',
            'No active BSSIDs for this physical AP.'
        )

    details = []

    # Reuse the existing BSSID detail implementation.
    for member in members:
        response = await ap_detail(
            member['bssid'], request, user
        )

        result = json.loads(response.body)

        details.append({
            'bssid': member['bssid'],
            'band': member['band'],
            'channel': member['channel'],
            'detail': result
        })

    meta = dict(details[0]['detail']['meta'])
    meta['refreshS'] = max(10, meta.get('refreshS') or 10)

    return JSONResponse(
        content={
            'meta': meta,
            'data': {
                'physical': dict(physical),
                'bssidCount': len(members),
                'details': details
            }
        },
        headers={'Cache-Control': 'no-store'}
    )



@client_detail_router.get('/clients/{mac}/identity-history')
async def client_identity_records(
    mac: str,
    request: Request,
    user=Depends(require_user)
):

    mac = mac.lower()

    if not re.fullmatch(
        r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}', mac
    ):
        raise AuthError(
            400, 'INVALID_REQUEST', 'Invalid station MAC.'
        )

    site, meta = await scope(request, user)

    if 'mac.full' not in meta['permissions']:
        raise AuthError(
            403, 'FORBIDDEN', 'Full MAC visibility required.'
        )

    window = meta['window']
    db = request.app.state.pg_pool

    records = await db.fetch("""
        SELECT valid_from, valid_to,
               host(ip) AS ip,
               device_type,
               mac_randomised
        FROM client_identity_history
        WHERE site_id=$1
          AND mac=$2::text::macaddr
          AND valid_from < to_timestamp($4::float8/1000)
          AND (
              valid_to IS NULL
              OR valid_to > to_timestamp($3::float8/1000)
          )
        ORDER BY valid_from
        LIMIT 1001
    """, site, mac, window['from'], window['to'])

    return envelope(meta, {
        'rows': [
            {
                'validFrom': epoch(r['valid_from']),
                'validTo': epoch(r['valid_to']),
                'ip': r['ip'],
                'deviceType': r['device_type'],
                'macRandomised': r['mac_randomised']
            }
            for r in records[:1000]
        ],
        'truncated': len(records) > 1000
    })