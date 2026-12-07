"""Scheduler dashboard with independent BSSID allocations."""

import json

from fastapi import APIRouter, Depends, Request

from app.database.influx import query_influx
from app.middleware.auth import AuthError, require_permission

from app.routes.overview import (
    epoch, number, predicate,
    chart, literal, now_ms
)

from app.routes.aps import radio_query
from app.services.monitor import scope, envelope


router = APIRouter(
    prefix='/api/v1/adwiser',
    tags=['Monitor scheduler']
)


@router.get('/scheduler')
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

    # Retrieve stored schedule versions.
    versions = await db.fetch('''
        SELECT *
        FROM schedule_version
        WHERE site_id=$1
        ORDER BY computed_at DESC
        LIMIT 100
    ''', site)

    selected = versions[0] if versions else None

    if 'version' in p:

        try:
            ver = int(p['version'])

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
            raise AuthError(
                404, 'NOT_FOUND',
                'Schedule version not found.'
            )

    # Retrieve scheduling performance.
    stats = await query_influx(influx, f'''
        SELECT

            date_bin(
                INTERVAL '{step} seconds', time
            ) AS bucket,

            avg(alloc_pct) AS alloc,
            avg(used_pct) AS used,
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
    ''')

    latest = stats[-1] if stats else {}

    # Retrieve controller queue metrics.
    queues = await query_influx(influx, f'''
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
            avg(deq_pps) AS deq_pps

        FROM ctrl_queue

        WHERE {where}

        GROUP BY flow_id
    ''')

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
    ack = await query_influx(influx, f'''
        SELECT
            bssid,
            avg(lat_p95_ms) AS p95

        FROM ack_fb

        WHERE {where}

        GROUP BY bssid
    ''')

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

        qseries = await query_influx(influx, f'''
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
        ''')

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
                'Stored detailed snapshot'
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