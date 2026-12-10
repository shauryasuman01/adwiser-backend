# === routes/client_history ===
"""Historical client data, chart aggregation and CSV export."""

import asyncio
import csv
import io
import json
import logging
import re
from datetime import datetime, timezone, timedelta

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from app.db import (
    query_influx, query_influx_window, query_influx_windows,
    influx_time_filter, parse_timestamp
)
from app.auth import AuthError, require_user
from app.api import scope, envelope
from app.api import epoch, literal, predicate


router = APIRouter(
    prefix='/api/v1/adwiser',
    tags=['Client History']
)

logger = logging.getLogger(__name__)

MAC_PATTERN = re.compile(
    r'(?:[0-9a-f]{2}:){5}[0-9a-f]{2}'
)

EXPORT_PAGE_SIZE = 1000
HISTORY_DAYS = 7
HISTORY_MAX_QUERIES = 1024
HISTORY_READ_SLOTS = asyncio.Semaphore(2)


# ======================================================
# 1. DATASET CONFIGURATION
# ======================================================

DATASETS = {
    'sta_inventory': ('mac', 'time'),
    'sta_link': ('mac', 'time,bssid'),
    'flow_inventory': ('mac', 'time,flow_id'),
    'flow_kpi': ('flow_id', 'time,flow_id,bssid'),
    'flow_lat_hist': ('flow_id', 'time,flow_id,le_ms'),
    'ctrl_queue': ('flow_id', 'time,flow_id,bssid'),
    'sched_flow': ('flow_id', 'time,flow_id,bssid'),

    'application_experience': (
        'client_id',
        'time,bssid,ssid,band,application'
    ),

    'association': (
        'association',
        'time,bssid'
    )
}


ENGINEERING_DATASETS = {
    'ctrl_queue',
    'sched_flow',
    'flow_lat_hist'
}


# Stable column order for CSV exports.
# Optional telemetry fields remain empty when unavailable.

CSV_COLUMNS = {

    'sta_inventory': [
        'time', 'site_id', 'mac',
        'hostname', 'ip',
        'device_type', 'mac_randomised'
    ],

    'sta_link': [
        'time', 'site_id', 'bssid', 'mac',
        'rssi_dbm', 'snr_db',
        'tx_mcs', 'rx_mcs', 'nss',
        'tx_phy_mbps', 'rx_phy_mbps',
        'tx_bytes', 'rx_bytes',
        'tx_retry_pct'
    ],

    'flow_inventory': [
        'time', 'site_id', 'flow_id',
        'mac', 'direction', 'managed',
        'lat_bound_ms', 'max_jitter_ms',
        'max_loss_pct', 'min_thpt_mbps'
    ],

    'flow_kpi': [
        'time', 'site_id', 'flow_id', 'bssid',
        'lat_p50_ms', 'lat_p95_ms',
        'lat_p99_ms', 'lat_max_ms',
        'jitter_ms', 'thpt_mbps',
        'pkts', 'lost_pkts',
        'deadline_miss', 'sla_state'
    ],

    'flow_lat_hist': [
        'time', 'site_id', 'flow_id',
        'le_ms', 'count'
    ],

    'ctrl_queue': [
        'time', 'site_id', 'flow_id', 'bssid',
        'depth_pkts', 'depth_bytes',
        'sojourn_p95_us',
        'enq_pps', 'deq_pps',
        'drops_ps', 'deadline_drops'
    ],

    'sched_flow': [
        'time', 'site_id', 'flow_id', 'bssid',
        'slots_alloc', 'slots_used'
    ],

    'application_experience': [
        'time', 'site_id', 'ssid', 'band',
        'bssid', 'application', 'client_id',
        'bytes_down', 'bytes_up'
    ],

    'association': [
        'time', 'bssid', 'oper_up'
    ],

    'events': [
        'event_id', 'ts', 'type',
        'severity', 'entity_type',
        'entity_id', 'message', 'details'
    ]
}


# ======================================================
# 2. CHART CONFIGURATION
# ======================================================

def metric(sql, columns, unit, label):

    return {
        'sql': sql,
        'columns': columns,
        'unit': unit,
        'label': label
    }


CHARTS = {

    'sta_link': {

        'group': ['bssid'],

        'metrics': {

            'rssi': metric(
                'avg(rssi_dbm)',
                ['rssi_dbm'],
                'dBm',
                'Mean RSSI'
            ),

            'snr': metric(
                'avg(snr_dbm)',
                ['snr_dbm'],
                'dB',
                'Mean SNR'
            ),

            'txMcs': metric(
                'last_value(tx_mcs ORDER BY time)',
                ['tx_mcs'],
                '',
                'Latest TX MCS'
            ),

            'rxMcs': metric(
                'last_value(rx_mcs ORDER BY time)',
                ['rx_mcs'],
                '',
                'Latest RX MCS'
            ),

            'nss': metric(
                'last_value(nss ORDER BY time)',
                ['nss'],
                '',
                'Spatial streams'
            ),

            'txPhy': metric(
                'avg(tx_phy_mbps)',
                ['tx_phy_mbps'],
                'Mbps',
                'Mean TX PHY rate'
            ),

            'rxPhy': metric(
                'avg(rx_phy_mbps)',
                ['rx_phy_mbps'],
                'Mbps',
                'Mean RX PHY rate'
            ),

            'retry': metric(
                'avg(tx_retry_pct)',
                ['tx_retry_pct'],
                '%',
                'Mean TX retry rate'
            ),

            'txBytes': metric(
                'sum(tx_bytes)',
                ['tx_bytes'],
                'bytes',
                'Total transmitted bytes'
            ),

            'rxBytes': metric(
                'sum(rx_bytes)',
                ['rx_bytes'],
                'bytes',
                'Total received bytes'
            )
        }
    },

    'flow_kpi': {

        'group': ['flow_id', 'bssid'],

        'metrics': {

            'p50': metric(
                'avg(lat_p50_ms)',
                ['lat_p50_ms'],
                'ms',
                'Mean reported p50'
            ),

            'p95': metric(
                'avg(lat_p95_ms)',
                ['lat_p95_ms'],
                'ms',
                'Mean reported p95'
            ),

            'p99': metric(
                'avg(lat_p99_ms)',
                ['lat_p99_ms'],
                'ms',
                'Mean reported p99'
            ),

            'worstP95': metric(
                'max(lat_p95_ms)',
                ['lat_p95_ms'],
                'ms',
                'Worst reported p95'
            ),

            'maxLatency': metric(
                'max(lat_max_ms)',
                ['lat_max_ms'],
                'ms',
                'Maximum reported latency'
            ),

            'jitter': metric(
                'avg(jitter_ms)',
                ['jitter_ms'],
                'ms',
                'Mean reported latency spread'
            ),

            'throughput': metric(
                'avg(thpt_mbps)',
                ['thpt_mbps'],
                'Mbps',
                'Mean observed throughput'
            ),

            'packets': metric(
                'sum(pkts)',
                ['pkts'],
                'packets',
                'Total offered packets'
            ),

            'lostPackets': metric(
                'sum(lost_pkts)',
                ['lost_pkts'],
                'packets',
                'Total lost packets'
            ),

            'lossPct': metric(
                '''
                100.0 * sum(lost_pkts)
                / NULLIF(sum(pkts), 0)
                ''',
                ['pkts', 'lost_pkts'],
                '%',
                'Packet loss percentage'
            ),

            'deadlineMisses': metric(
                'sum(deadline_miss)',
                ['deadline_miss'],
                'packets',
                'Total deadline misses'
            ),

            'compliance': metric(
                '''
                avg(
                    CASE
                        WHEN sla_state IN (0,1)
                            THEN 100.0
                        WHEN sla_state = 2
                            THEN 0.0
                        ELSE NULL
                    END
                )
                ''',
                ['sla_state'],
                '%',
                'SLA observation compliance'
            )
        }
    },

    'flow_lat_hist': {

        'group': ['flow_id', 'le_ms'],

        'metrics': {

            'packets': metric(
                'sum(count)',
                ['count'],
                'packets',
                'Cumulative reported packet count'
            )
        }
    },

    'ctrl_queue': {

        'group': ['flow_id', 'bssid'],

        'metrics': {

            'depth': metric(
                'avg(depth_pkts)',
                ['depth_pkts'],
                'packets',
                'Mean queue depth'
            ),

            'maxDepth': metric(
                'max(depth_pkts)',
                ['depth_pkts'],
                'packets',
                'Maximum queue depth'
            ),

            'depthBytes': metric(
                'avg(depth_bytes)',
                ['depth_bytes'],
                'bytes',
                'Mean queued bytes'
            ),

            'sojourn': metric(
                'avg(sojourn_p95_us)',
                ['sojourn_p95_us'],
                'us',
                'Mean reported p95 sojourn time'
            ),

            'enqueue': metric(
                'avg(enq_pps)',
                ['enq_pps'],
                'packets/s',
                'Mean enqueue rate'
            ),

            'dequeue': metric(
                'avg(deq_pps)',
                ['deq_pps'],
                'packets/s',
                'Mean dequeue rate'
            ),

            'drops': metric(
                'avg(drops_ps)',
                ['drops_ps'],
                'packets/s',
                'Mean drop rate'
            ),

            'deadlineDrops': metric(
                'sum(deadline_drops)',
                ['deadline_drops'],
                'packets',
                'Reported deadline drops'
            )
        }
    },

    'sched_flow': {

        'group': ['flow_id', 'bssid'],

        'metrics': {

            'allocated': metric(
                'avg(slots_alloc)',
                ['slots_alloc'],
                'slots',
                'Mean allocated slots'
            ),

            'used': metric(
                'avg(slots_used)',
                ['slots_used'],
                'slots',
                'Mean used slots'
            ),

            'utilisation': metric(
                '''
                100.0 * sum(slots_used)
                / NULLIF(sum(slots_alloc), 0)
                ''',
                ['slots_used', 'slots_alloc'],
                '%',
                'Observed slot utilisation'
            )
        }
    },

    'application_experience': {

        'group': ['bssid', 'application'],

        'metrics': {

            'downloadBytes': metric(
                'sum(bytes_down)',
                ['bytes_down'],
                'bytes',
                'Total downloaded bytes'
            ),

            'uploadBytes': metric(
                'sum(bytes_up)',
                ['bytes_up'],
                'bytes',
                'Total uploaded bytes'
            )
        }
    },

    'association': {

        'group': ['bssid'],

        'metrics': {

            'observations': metric(
                'count(*)',
                [],
                'samples',
                'Positive association observations'
            )
        }
    }
}


# ======================================================
# 3. VALIDATION AND PERMISSIONS
# ======================================================

def validate_mac(mac):

    mac = mac.lower()

    if not MAC_PATTERN.fullmatch(mac):

        raise AuthError(
            400,
            'INVALID_REQUEST',
            'Invalid station MAC address.'
        )

    return mac


def check_permission(meta):

    if 'mac.full' not in meta['permissions']:

        raise AuthError(
            403,
            'FORBIDDEN',
            'Full MAC visibility is required.'
        )


def allowed_datasets(meta):

    engineering = (
        'details.engineering' in meta['permissions']
    )

    return {
        name: config

        for name, config in DATASETS.items()

        if engineering
        or name not in ENGINEERING_DATASETS
    }


def validate_dataset(dataset, meta):

    if dataset != 'events' and dataset not in DATASETS:

        raise AuthError(
            400,
            'INVALID_REQUEST',
            'Unsupported historical dataset.'
        )

    if (
        dataset != 'events'
        and dataset not in allowed_datasets(meta)
    ):

        raise AuthError(
            403,
            'FORBIDDEN',
            'Engineering permission is required.'
        )


def custom_window(meta):

    window = meta['window']

    if window['range'] != 'custom':

        raise AuthError(
            400,
            'INVALID_REQUEST',
            'Provide a custom start and end time.'
        )

    return window



def history_time(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc)


def history_where(site, start, end):
    return f"site_id={literal(site)} AND {influx_time_filter(start, end)}"


async def history_prefix(influx, start, end, build_sql, max_rows=None):
    async with HISTORY_READ_SLOTS:
        return await query_influx_window(
            influx, start, end, build_sql, max_rows=max_rows
        )


async def history_windows(
    influx, start, end, build_sql,
    span=timedelta(hours=1), max_rows=None
):
    """Use the shared bounded query iterator with a history-specific limit."""
    iterator = query_influx_windows(
        influx, start, end, build_sql,
        span=span, max_rows=max_rows,
        max_windows=HISTORY_MAX_QUERIES
    )

    try:
        while True:
            # Do not hold the history slot while yielding to the caller.
            async with HISTORY_READ_SLOTS:
                try:
                    rows, _, _ = await anext(iterator)
                except StopAsyncIteration:
                    return

            yield rows
    finally:
        await iterator.aclose()


async def history_records(
    influx, site, table, columns, condition,
    order, start, end, limit, offset, previous
):
    """Return one globally ordered page without loading the entire range."""
    lower, upper = history_time(start), history_time(end)

    if previous is not None:
        lower = max(lower, parse_timestamp(previous['time']))

    cursor = cursor_filter(order, previous)
    result = []
    budget = HISTORY_MAX_QUERIES
    span = timedelta(minutes=5)

    def count_sql(a, b):
        return (
            f"SELECT count(*) AS n FROM {table} "
            f"WHERE {history_where(site, a, b)} "
            f"AND {condition}{cursor}"
        )

    while lower < upper and len(result) < limit:
        budget -= 1
        if budget < 0:
            raise RuntimeError('Historical page query budget exceeded')

        boundary = min(
            lower + (timedelta(hours=1) if offset else span),
            upper
        )

        if offset:
            counts, boundary = await history_prefix(
                influx, lower, boundary, count_sql
            )
            n = int(counts[0]['n']) if counts else 0

            if offset >= n:
                offset -= n
                lower = boundary
                continue

        remaining = limit - len(result)

        def page_sql(a, b):
            return (
                f"SELECT {columns} FROM {table} "
                f"WHERE {history_where(site, a, b)} "
                f"AND {condition}{cursor} "
                f"ORDER BY {order} LIMIT {remaining} OFFSET {offset}"
            )

        rows, covered_end = await history_prefix(
            influx, lower, boundary, page_sql
        )

        if offset and covered_end < boundary:
            counts, counted_end = await history_prefix(
                influx, lower, covered_end, count_sql
            )
            if counted_end != covered_end:
                raise RuntimeError('Offset count/read split mismatch')

            n = int(counts[0]['n']) if counts else 0
            offset = max(0, offset - n)
        else:
            offset = 0

        result.extend(rows)

        span = (
            timedelta(minutes=5) if rows
            else min(span * 2, timedelta(hours=1))
        )
        lower = covered_end

    return result


async def history_bounds(influx, site, table, condition, start, end):
    lower, upper = history_time(start), history_time(end)
    span = timedelta(hours=6)

    def build_sql(a, b):
        return (
            f"SELECT min(time) AS first, max(time) AS last FROM {table} "
            f"WHERE {history_where(site, a, b)} AND {condition}"
        )

    first = None

    async for rows in history_windows(
        influx, lower, upper, build_sql, span=span
    ):
        if rows and rows[0].get('first') is not None:
            first = epoch(rows[0]['first'])
            break

    if first is None:
        return None, None

    boundary = upper
    first_window = max(lower, history_time(first))

    while boundary > first_window:
        left = max(first_window, boundary - span)
        last = None

        async for rows in history_windows(
            influx, left, boundary, build_sql, span=span
        ):
            if rows and rows[0].get('last') is not None:
                value = epoch(rows[0]['last'])
                last = value if last is None else max(last, value)

        if last is not None:
            return first, last

        boundary = left

    return first, first


def history_aggregate_plan(metrics):
    """Convert explicitly supported metrics to mergeable partial states."""
    plan, expressions = {}, []

    for name, config in metrics.items():
        sql = ' '.join(config['sql'].split())
        key = f'm{len(plan)}'

        ratio = re.fullmatch(
            r'100\.0 \* sum\((\w+)\) / NULLIF\(sum\((\w+)\), 0\)',
            sql, re.I
        )
        avg = re.fullmatch(r'avg\((.*)\)', sql, re.I)

        if ratio:
            num, den = ratio.groups()
            plan[name] = ('ratio', key)
            expressions += [
                f'sum({num}) AS {key}_a',
                f'sum({den}) AS {key}_b'
            ]
        elif avg:
            expression = avg.group(1)
            plan[name] = ('avg', key)
            expressions += [
                f'sum(CAST(({expression}) AS DOUBLE)) AS {key}_a',
                f'count(({expression})) AS {key}_b'
            ]
        elif re.fullmatch(r'(sum\(\w+\)|count\(\*\))', sql, re.I):
            plan[name] = ('sum', key)
            expressions.append(f'{sql} AS {key}_a')
        elif re.fullmatch(r'max\(\w+\)', sql, re.I):
            plan[name] = ('max', key)
            expressions.append(f'{sql} AS {key}_a')
        elif re.fullmatch(r'last_value\(\w+ ORDER BY time\)', sql, re.I):
            plan[name] = ('last', key)
            expressions.append(f'{sql} AS {key}_a')
        else:
            raise RuntimeError(f'Unsupported historical aggregate: {name}')

    return plan, expressions


def history_merge(state, row, plan):
    state['samples'] += int(row['samples'])
    first, last = epoch(row['first_seen']), epoch(row['last_seen'])

    state['first_seen'] = (
        first if state['first_seen'] is None
        else min(state['first_seen'], first)
    )
    state['last_seen'] = (
        last if state['last_seen'] is None
        else max(state['last_seen'], last)
    )

    for name, (kind, key) in plan.items():
        a, b = row.get(key + '_a'), row.get(key + '_b')
        prev = state['values'].get(name)

        if kind == 'last':
            if prev is None or last >= prev[0]:
                state['values'][name] = (last, a)
        elif kind == 'max':
            if a is not None:
                state['values'][name] = a if prev is None else max(a, prev)
        elif kind == 'sum':
            if a is not None:
                state['values'][name] = a if prev is None else a + prev
        else:
            old_a, old_b = prev if prev is not None else (None, None)
            state['values'][name] = (
                old_a if a is None else a if old_a is None else old_a + a,
                old_b if b is None else b if old_b is None else old_b + b
            )


def history_finalize(state, plan):
    row = dict(
        state['identity'],
        samples=state['samples'],
        first_seen=state['first_seen'],
        last_seen=state['last_seen']
    )

    if 'bucket' in state:
        row['bucket'] = state['bucket']

    for name, (kind, _) in plan.items():
        value = state['values'].get(name)

        if value is not None and kind in ('avg', 'ratio'):
            a, b = value
            value = (
                a / b * (100 if kind == 'ratio' else 1)
                if a is not None and b else None
            )
        elif value is not None and kind == 'last':
            value = value[1]

        row[name] = value

    return row


async def history_charts(
    influx, site, table, condition, groups, metrics, step, start, end
):
    """Compute charts and summary together from bounded aggregate results."""
    plan, expressions = history_aggregate_plan(metrics)
    group_sql = ','.join(groups)
    selections = ','.join(
        groups + [
            'count(*) AS samples',
            'min(time) AS first_seen',
            'max(time) AS last_seen'
        ] + expressions
    )

    def build_sql(a, b):
        return (
            f"SELECT date_bin(INTERVAL '{step} seconds', time) AS bucket, "
            f"{selections} FROM {table} WHERE {history_where(site, a, b)} "
            f"AND {condition} GROUP BY bucket,{group_sql} "
            f"ORDER BY bucket,{group_sql} LIMIT 2001"
        )

    buckets, summaries = {}, {}
    step_ms = step * 1000
    aligned_start = start // step_ms * step_ms
    bucket_count = (end - aligned_start + step_ms - 1) // step_ms

    def empty(row, bucket=False):
        state = {
            'identity': {g: row[g] for g in groups},
            'samples': 0,
            'first_seen': None,
            'last_seen': None,
            'values': {}
        }

        if bucket:
            state['bucket'] = epoch(row['bucket'])

        return state

    async for rows in history_windows(
        influx, history_time(start), history_time(end), build_sql,
        span=timedelta(hours=1), max_rows=2000
    ):
        for row in rows:
            key = tuple(row[g] for g in groups)
            bucket_key = (epoch(row['bucket']), key)

            if key not in summaries:
                if (len(summaries) + 1) * bucket_count > 16000 or len(summaries) >= 128:
                    raise RuntimeError('History chart group limit exceeded')
                summaries[key] = empty(row)

            if bucket_key not in buckets:
                if len(buckets) >= 16000:
                    raise RuntimeError('History chart cell limit exceeded')
                buckets[bucket_key] = empty(row, True)

            history_merge(buckets[bucket_key], row, plan)
            history_merge(summaries[key], row, plan)

    return (
        [history_finalize(buckets[k], plan) for k in sorted(buckets)],
        [history_finalize(summaries[k], plan) for k in sorted(summaries)]
    )


# ======================================================
# 4. DATABASE DISCOVERY
# ======================================================

async def existing_tables(influx):

    rows = await query_influx(
        influx,
        '''
        SELECT table_name
        FROM information_schema.tables
        '''
    )

    return {
        r['table_name']
        for r in rows
    }


async def existing_columns(influx, table):

    rows = await query_influx(influx, f'''
        SELECT column_name
        FROM information_schema.columns
        WHERE table_name={literal(table)}
    ''')

    return {
        r['column_name']
        for r in rows
    }


async def get_flow_ids(
    db,
    influx,
    site,
    mac,
    tables
):

    # Include deterministic schema v3 identifiers.
    ids = {
        f'{mac}-uplink',
        f'{mac}-downlink'
    }

    # Include retired and manually configured flows.
    rows = await db.fetch('''
        SELECT flow_id
        FROM flow
        WHERE site_id=$1
            AND mac=$2::text::macaddr
    ''', site, mac)

    ids.update(
        r['flow_id']
        for r in rows
    )

    # Include historical flow identifiers.
    if 'flow_inventory' in tables:

        end = datetime.now(timezone.utc)
        start = end - timedelta(days=HISTORY_DAYS)

        def build_sql(lower, upper):
            return (
                "SELECT DISTINCT flow_id FROM flow_inventory WHERE "
                f"{history_where(site, lower, upper)} AND mac={literal(mac)} "
                "LIMIT 10001"
            )

        async for historical in history_windows(
            influx, start, end, build_sql,
            span=timedelta(hours=24), max_rows=10000
        ):
            ids.update(r['flow_id'] for r in historical)

            if len(ids) > 10000:
                raise RuntimeError('Client historical flow limit exceeded')

    return sorted(ids)


def measurement(dataset):

    if dataset == 'association':
        return 'ap_radio'

    return dataset


def identity_filter(dataset, mac, flow_ids):

    column = DATASETS[dataset][0]

    if column == 'flow_id':

        if not flow_ids:
            return '1=0'

        values = ','.join(
            literal(fid)
            for fid in flow_ids
        )

        return f'flow_id IN ({values})'

    if column == 'association':

        pattern = '%"' + mac + '"%'

        return (
            'oper_up=TRUE '
            'AND associated_macs_json LIKE '
            + literal(pattern)
        )

    return f'{column}={literal(mac)}'


async def history_context(request, user):

    db = request.app.state.pg_pool
    influx = request.app.state.influx_client

    site, meta = await scope(request, user)

    check_permission(meta)

    return db, influx, site, meta


async def resolve_sources(
    db,
    influx,
    site,
    mac,
    dataset
):

    tables = await existing_tables(influx)

    needs_flows = (
        dataset == 'events'
        or DATASETS[dataset][0] == 'flow_id'
    )

    flow_ids = (

        await get_flow_ids(
            db, influx, site, mac, tables
        )

        if needs_flows

        else []
    )

    return tables, flow_ids


# ======================================================
# 5. KEYSET PAGINATION FOR CSV EXPORT
# ======================================================

def cursor_filter(order, previous):

    """
    Continue after the previous row using the complete
    time and tag ordering key.
    """

    if previous is None:
        return ''

    keys = order.split(',')

    terms = []
    equal = []

    for key in keys:

        value = previous[key]

        if value is None:
            raise ValueError(
                f'Missing export cursor field: {key}'
            )

        if key == 'time':

            value_sql = (
                'TIMESTAMP ' + literal(value)
            )

        else:

            value_sql = literal(value)

        terms.append(

            '('

            + ' AND '.join(
                equal + [f'{key}>{value_sql}']
            )

            + ')'
        )

        equal.append(
            f'{key}={value_sql}'
        )

    return (
        ' AND (' + ' OR '.join(terms) + ')'
    )


# ======================================================
# 6. SHARED RAW DATA QUERY
# ======================================================

async def fetch_records(
    db,
    influx,
    site,
    mac,
    dataset,
    start,
    end,
    tables,
    flow_ids,
    limit,
    offset=0,
    previous=None
):

    # PostgreSQL event records.
    if dataset == 'events':

        args = [
            site,
            start,
            end,
            mac,
            flow_ids
        ]

        cursor = ''

        if previous is not None:

            args.extend([
                previous['ts'],
                previous['event_id']
            ])

            cursor = '''
                AND (ts,event_id) >
                    ($6::timestamptz,$7::text)
            '''

        args.extend([limit, offset])

        rows = await db.fetch(f'''
            SELECT
                event_id,
                ts,
                type,
                severity,
                entity_type,
                entity_id,
                message,
                details

            FROM event

            WHERE site_id=$1

                AND ts >= to_timestamp(
                    $2::double precision/1000
                )

                AND ts < to_timestamp(
                    $3::double precision/1000
                )

                AND (
                    (
                        entity_type='client'
                        AND entity_id=$4
                    )
                    OR
                    (
                        entity_type='flow'
                        AND entity_id=ANY($5::text[])
                    )
                )

                {cursor}

            ORDER BY ts,event_id

            LIMIT ${len(args)-1}
            OFFSET ${len(args)}

        ''', *args)

        return [
            dict(r) for r in rows
        ]

    # InfluxDB telemetry records.
    table = measurement(dataset)

    if table not in tables:
        return []

    condition = identity_filter(dataset, mac, flow_ids)
    order = DATASETS[dataset][1]
    columns = 'time,bssid,oper_up' if dataset == 'association' else '*'

    return await history_records(
        influx, site, table, columns, condition, order,
        start, end, limit, offset, previous
    )


def public_record(record, dataset, meta):

    row = dict(record)

    if dataset == 'events':

        row['ts'] = epoch(row['ts'])

        if 'details.engineering' in meta['permissions']:

            if isinstance(row.get('details'), str):

                row['details'] = json.loads(
                    row['details']
                )

        else:

            row.pop('details', None)

    return row


# ======================================================
# 7. HISTORY AVAILABILITY API
# ======================================================

@router.get('/clients/{mac}/history/availability')
async def history_availability(
    mac: str,
    request: Request,
    user=Depends(require_user)
):

    mac = validate_mac(mac)

    db, influx, site, meta = await history_context(
        request, user
    )

    available = []
    history_end = meta['generatedAt']
    history_start = history_end - HISTORY_DAYS * 86400000

    try:

        tables = await existing_tables(influx)

        flow_ids = await get_flow_ids(
            db, influx, site, mac, tables
        )

        for dataset in allowed_datasets(meta):

            table = measurement(dataset)

            if table not in tables:
                continue

            condition = identity_filter(
                dataset, mac, flow_ids
            )

            first, last = await history_bounds(
                influx, site, table, condition, history_start, history_end
            )

            if first is not None:
                available.append({
                    'dataset': dataset, 'from': first, 'to': last
                })

        event_range = await db.fetchrow('''
            SELECT
                min(ts) AS first,
                max(ts) AS last

            FROM event

            WHERE site_id=$1
                AND ts >= to_timestamp($4::double precision/1000)
                AND ts < to_timestamp($5::double precision/1000)

                AND (
                    (
                        entity_type='client'
                        AND entity_id=$2
                    )
                    OR
                    (
                        entity_type='flow'
                        AND entity_id=ANY($3::text[])
                    )
                )
        ''', site, mac, flow_ids, history_start, history_end)

        if (
            event_range
            and event_range['first'] is not None
        ):

            available.append({
                'dataset': 'events',
                'from': epoch(event_range['first']),
                'to': epoch(event_range['last'])
            })

    except Exception as exc:

        logger.exception(
            'History availability query failed'
        )

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'Historical data could not be queried.'
        ) from exc

    first = min(
        (r['from'] for r in available),
        default=None
    )

    last = max(
        (r['to'] for r in available),
        default=None
    )

    return envelope(meta, {

        'mac': mac,

        'available': bool(available),

        'availableFrom': first,

        'availableTo': last,

        'availableToExclusive': (
            last+1 if last is not None else None
        ),

        'datasets': available,

        'chartDatasets': [
            r['dataset']
            for r in available
            if r['dataset'] in CHARTS
        ],

        'canExport': (
            'export.csv' in meta['permissions']
        )
    })


# ======================================================
# 8. PAGINATED RAW HISTORY API
# ======================================================

@router.get('/clients/{mac}/history')
async def client_history(
    mac: str,
    request: Request,
    user=Depends(require_user)
):

    mac = validate_mac(mac)

    db, influx, site, meta = await history_context(
        request, user
    )

    window = custom_window(meta)

    dataset = request.query_params.get(
        'dataset', 'sta_link'
    )

    validate_dataset(dataset, meta)

    try:

        limit = int(
            request.query_params.get(
                'limit', '1000'
            )
        )

        offset = int(
            request.query_params.get(
                'offset', '0'
            )
        )

        if (
            not 1 <= limit <= 1000
            or not 0 <= offset <= 9223372036854775807
        ):
            raise ValueError

    except ValueError:

        raise AuthError(
            400,
            'INVALID_REQUEST',
            'Invalid pagination parameters.'
        )

    start = window['from']
    end = window['to']

    try:

        tables, flow_ids = await resolve_sources(
            db, influx, site, mac, dataset
        )

        rows = await fetch_records(
            db,
            influx,
            site,
            mac,
            dataset,
            start,
            end,
            tables,
            flow_ids,
            limit+1,
            offset
        )

        records = [

            public_record(r, dataset, meta)

            for r in rows[:limit]
        ]

    except Exception as exc:

        logger.exception(
            'Historical records query failed'
        )

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'Historical data retrieval failed.'
        ) from exc

    has_more = len(rows) > limit

    return envelope(meta, {

        'mac': mac,
        'dataset': dataset,

        'from': start,
        'to': end,

        'count': len(records),

        'limit': limit,
        'offset': offset,

        'hasMore': has_more,

        'nextOffset': (
            offset+len(records)
            if has_more
            else None
        ),

        'records': records
    })


# ======================================================
# 9. CHART AND SUMMARY API
# ======================================================


def histogram_percentiles(rows):
    """Interpret merged cumulative histogram rows per flow.

    le_ms is a string tag. The highest available finite bound gives
    the number of observations covered by that bound, not necessarily
    all delivered packets. Never invent a denominator or an AP label.
    """
    import math

    by_flow = {}

    for row in rows:
        flow = row.get('flow_id')
        if flow is None:
            continue

        try:
            bound = float(row['le_ms'])
            count = row['packets']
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

            by_flow.setdefault(flow, []).append(
                (bound, int(count), samples)
            )

        except (KeyError, ValueError, TypeError, OverflowError):
            by_flow.setdefault(flow, []).append(None)

    result = []

    for flow, values in sorted(by_flow.items()):
        record = {
            'flow_id': flow,
            'coveredPackets': None,
            'highestBoundMs': None,
            'p50': None,
            'p95': None,
            'p99': None,
            'status': 'unavailable'
        }

        if any(v is None for v in values):
            result.append(record)
            continue

        ordered = sorted(values)

        bounds = [v[0] for v in ordered]
        counts = [v[1] for v in ordered]
        sample_counts = {v[2] for v in ordered}

        # Reject visibly inconsistent bucket sets or cumulative counts.
        # Equal sample counts alone cannot prove timestamp completeness.
        if (
            len(set(bounds)) != len(bounds)
            or len(sample_counts) != 1
            or any(a > b for a, b in zip(counts, counts[1:]))
        ):
            result.append(record)
            continue

        total = counts[-1]
        record['coveredPackets'] = total
        record['highestBoundMs'] = bounds[-1]

        if total:
            for name, pct in [('p50', 50), ('p95', 95), ('p99', 99)]:
                rank = (total * pct + 99) // 100
                record[name] = next(
                    bound
                    for bound, count, _ in ordered
                    if count >= rank
                )

            record['status'] = 'covered-population-upper-bound'
        else:
            record['status'] = 'no-covered-packets'

        result.append(record)

    return result


@router.get('/clients/{mac}/history/charts')
async def client_history_charts(
    mac: str,
    request: Request,
    user=Depends(require_user)
):

    mac = validate_mac(mac)

    db, influx, site, meta = await history_context(
        request, user
    )

    window = custom_window(meta)

    dataset = request.query_params.get(
        'dataset', 'sta_link'
    )

    validate_dataset(dataset, meta)

    if dataset not in CHARTS:

        raise AuthError(
            400,
            'INVALID_REQUEST',
            'Charts are not supported for this dataset.'
        )

    spec = CHARTS[dataset]

    groups = spec['group']
    metrics = spec['metrics']

    step = window['bucketS']

    step_ms = step*1000

    start = window['from']
    end = window['to']

    aligned_start = start//step_ms*step_ms

    bucket_count = (
        end-aligned_start+step_ms-1
    )//step_ms

    table = measurement(dataset)

    available_metrics = {}

    try:

        tables, flow_ids = await resolve_sources(
            db, influx, site, mac, dataset
        )

        rows = []
        summaries = []

        if table in tables:

            columns = await existing_columns(
                influx, table
            )

            # Only query metrics whose columns exist.
            available_metrics = {

                name: config

                for name, config in metrics.items()

                if set(config['columns']) <= columns
            }

            condition = identity_filter(dataset, mac, flow_ids)

            rows, summaries = await history_charts(
                influx, site, table, condition, groups,
                available_metrics, step, start, end
            )

        # Retrieve actual configured flow directions.
        directions = {}

        if 'flow_id' in groups:

            configs = await db.fetch('''
                SELECT
                    flow_id,
                    direction
                FROM flow
                WHERE site_id=$1
                    AND mac=$2::text::macaddr
            ''', site, mac)

            directions = {
                r['flow_id']: r['direction']
                for r in configs
            }

    except Exception as exc:

        logger.exception(
            'History chart aggregation failed'
        )

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'Historical chart aggregation failed.'
        ) from exc

    def group_identity(row):

        identity = {
            key: row[key]
            for key in groups
        }

        flow_id = identity.get('flow_id')

        if flow_id:

            direction = directions.get(flow_id)

            # Fall back to the v3 naming convention.
            if direction is None:

                if flow_id.endswith('-uplink'):
                    direction = 'uplink'

                elif flow_id.endswith('-downlink'):
                    direction = 'downlink'

            identity['direction'] = direction

        return identity

    chart_groups = {}

    for row in rows:

        key = tuple(
            row[g] for g in groups
        )

        if key not in chart_groups:

            chart_groups[key] = {

                'identity': group_identity(row),

                'samples': [0]*bucket_count,

                'series': {

                    name: [None]*bucket_count

                    for name in metrics
                }
            }

        timestamp = epoch(row['bucket'])

        if timestamp is None:
            continue

        index = (
            timestamp-aligned_start
        )//step_ms

        if not 0 <= index < bucket_count:
            continue

        item = chart_groups[key]

        item['samples'][index] = row['samples']

        for name in metrics:

            item['series'][name][index] = (
                row.get(name)
            )

    summary = []

    for row in summaries:

        summary.append({

            'identity': group_identity(row),

            'samples': row['samples'],

            'firstObserved': epoch(
                row.get('first_seen')
            ),

            'lastObserved': epoch(
                row.get('last_seen')
            ),

            'metrics': {

                name: row.get(name)

                for name in metrics
            }
        })

    warnings = []

    if dataset == 'flow_kpi':

        warnings.append(
            'Mean reported percentiles are not '
            'percentiles of the combined packet population.'
        )
        warnings.append(
            'Throughput is the mean of observed samples, not a '
            'complete wall-clock interval rate. Missing telemetry '
            'is not zero traffic.'
        )
        warnings.append(
            'Reported jitter is generator p95 minus p50 '
            '(latency spread), not inter-packet delay variation. '
            'Deadline misses include lost packets and late departures; '
            'late departures can originate in earlier intervals.'
        )

    if dataset == 'association':

        warnings.append(
            'Only positive association observations are '
            'represented. Missing observations do not '
            'establish disconnection.'
        )

    if dataset == 'sta_link':

        warnings.append(
            'Byte totals assume the schema v3 '
            'interval-byte convention. Retry percentage is an '
            'observation-weighted mean, not a packet-weighted retry ratio.'
        )

    histogram_extra = {}

    if dataset == 'flow_lat_hist':

        # Existing engineering-only dataset permission is preserved.
        # The estimates describe only the covered histogram population.
        histogram_extra['histogramPercentiles'] = histogram_percentiles(
            summaries
        ) if 'packets' in available_metrics else []

        warnings.append(
            'Histogram estimates are flow-level bucket upper bounds '
            'for observations covered by the highest reported threshold. '
            'Packets beyond that threshold and missing histogram samples '
            'cannot be reconstructed. No BSSID attribution is available.'
        )

    return envelope(meta, {

        'mac': mac,
        'dataset': dataset,

        'from': start,
        'to': end,

        'start': aligned_start,
        'stepMs': step_ms,
        'bucketCount': bucket_count,

        'metrics': [

            {
                'key': name,
                'label': config['label'],
                'unit': config['unit'],

                'available': (
                    name in available_metrics
                )
            }

            for name, config in metrics.items()
        ],

        'groups': list(chart_groups.values()),

        'summary': summary,

        'warnings': warnings,
        **histogram_extra
    })


# ======================================================
# 10. CSV SERIALISATION
# ======================================================

def csv_value(value):

    if value is None:
        return ''

    if isinstance(value, (dict, list)):

        return json.dumps(
            value,
            separators=(',', ':'),
            ensure_ascii=False
        )

    if isinstance(value, str):

        # Prevent spreadsheet formula injection from
        # untrusted telemetry and event text.
        stripped = value.lstrip()

        if (
            stripped.startswith(('=', '+', '-', '@'))
            or value.startswith(('\t', '\r', '\n'))
        ):

            return "'" + value

    if hasattr(value, 'isoformat'):
        return value.isoformat()

    return value


def csv_chunk(columns, records, header=False):

    buffer = io.StringIO(newline='')

    writer = csv.DictWriter(

        buffer,

        fieldnames=columns,

        extrasaction='ignore'
    )

    if header:
        writer.writeheader()

    for record in records:

        writer.writerow({

            column: csv_value(
                record.get(column)
            )

            for column in columns
        })

    return buffer.getvalue()


# ======================================================
# 11. COMPLETE CSV EXPORT API
# ======================================================

@router.get('/clients/{mac}/history/export')
async def client_history_export(
    mac: str,
    request: Request,
    user=Depends(require_user)
):

    mac = validate_mac(mac)

    db, influx, site, meta = await history_context(
        request, user
    )

    if 'export.csv' not in meta['permissions']:

        raise AuthError(
            403,
            'FORBIDDEN',
            'CSV export permission is required.'
        )

    window = custom_window(meta)

    dataset = request.query_params.get(
        'dataset', 'sta_link'
    )

    validate_dataset(dataset, meta)

    start = window['from']
    end = window['to']

    columns = list(CSV_COLUMNS[dataset])

    if (
        dataset == 'events'
        and 'details.engineering' not in meta['permissions']
    ):

        columns.remove('details')

    # Fetch the first page before starting the response.
    # Initial database failures can still return HTTP 503.
    try:

        tables, flow_ids = await resolve_sources(
            db, influx, site, mac, dataset
        )

        first_page = await fetch_records(

            db,
            influx,
            site,
            mac,
            dataset,
            start,
            end,
            tables,
            flow_ids,
            EXPORT_PAGE_SIZE
        )

    except Exception as exc:

        logger.exception(
            'CSV export initialisation failed'
        )

        raise AuthError(
            503,
            'INTERNAL_ERROR',
            'CSV export could not be started.'
        ) from exc

    async def stream_csv():

        rows = first_page

        yield csv_chunk(
            columns,
            [],
            header=True
        )

        try:

            while rows:

                yield csv_chunk(

                    columns,

                    [
                        public_record(
                            row, dataset, meta
                        )
                        for row in rows
                    ]
                )

                if len(rows) < EXPORT_PAGE_SIZE:
                    break

                # Continue after the final complete key.
                # No increasing OFFSET during export.
                previous = rows[-1]

                rows = await fetch_records(

                    db,
                    influx,
                    site,
                    mac,
                    dataset,
                    start,
                    end,
                    tables,
                    flow_ids,
                    EXPORT_PAGE_SIZE,

                    previous=previous
                )

        except asyncio.CancelledError:

            logger.info(
                'Client CSV export cancelled'
            )

            raise

        except Exception:

            logger.exception(
                'CSV export interrupted'
            )

            # Do not silently report a truncated export
            # as a successful completed download.
            raise

    filename = (

        f"client-{mac.replace(':', '-')}-"
        f"{dataset}-{start}-{end}.csv"
    )

    return StreamingResponse(

        stream_csv(),

        media_type='text/csv',

        headers={

            'Content-Disposition': (
                f'attachment; filename="{filename}"'
            ),

            'Cache-Control': 'no-store',

            'X-Content-Type-Options': 'nosniff',

            'X-Accel-Buffering': 'no'
        }
    )