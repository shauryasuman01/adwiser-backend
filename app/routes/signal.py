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

from app.database.influx import query_influx
from app.middleware.auth import AuthError, require_permission
from app.routes.overview import literal, now_ms, number, epoch


router = APIRouter(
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

SAMPLE_MS = 20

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


def rate(value):

    value = number(value)

    return (
        value*8/(SAMPLE_MS/1000)/1_000_000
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
                'latencies': [],
                'offered': 0,
                'lost': 0
            }
        )

        latency = number(r.get('latency'))

        if latency is not None:
            item['latencies'].append(latency)

        item['offered'] += (
            number(r.get('offered')) or 0
        )

        item['lost'] += (
            number(r.get('lost')) or 0
        )

    return {

        key: {

            'latency': mean(item['latencies']),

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

        'Client latency is the mean of reported '
        'flow p50 values.',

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

            'throughputDown': rate(r.get('tx')),
            'throughputUp': rate(r.get('rx')),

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

                history['throughputDown'][i] = rate(
                    weighted(records, 'tx')
                )

                history['throughputUp'][i] = rate(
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
                    rate(r.get('tx'))
                    for r in records
                ])

                history['trafficUp'][i] = total([
                    rate(r.get('rx'))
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

@router.get('/filters')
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

@router.get('/dashboard/performance')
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

@router.get('/stream/performance')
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
            from app.middleware.auth import require_user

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