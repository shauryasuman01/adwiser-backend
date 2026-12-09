# === workers/inventory_sync ===
import asyncio
import logging

from app.db import get_inventory
from app.db import register_inventory


logger = logging.getLogger(__name__)


async def sync_inventory_once(pool, client):

    inventory = await get_inventory(client)

    result = await register_inventory(
        pool,
        inventory
    )

    logger.info(
        "Inventory synchronisation successful: %s",
        result
    )

    return result


async def run_inventory_sync(
    pool,
    client,
    stop_event,
    interval_s=60
):

    if interval_s <= 0:
        raise ValueError("Invalid synchronisation interval")

    logger.info(
        "Inventory worker started"
    )

    while not stop_event.is_set():

        try:
            await sync_inventory_once(pool, client)

        except Exception:
            logger.exception(
                "Inventory synchronisation failed"
            )

        try:
            await asyncio.wait_for(
                stop_event.wait(),
                timeout=interval_s
            )

        except asyncio.TimeoutError:
            pass

    logger.info(
        "Inventory worker stopped"
    )


# === workers/schedule_sync ===
"""Persist sampled generator schedule snapshots from InfluxDB to PostgreSQL."""
import asyncio
import json
import logging

from app.db import query_influx
from app.db import parse_timestamp

logger = logging.getLogger(__name__)


def validate_snapshot(row):
    """Validate allocation bounds and per-radio non-overlap.

    Returns the decoded allocation list. Values are microseconds and slot
    indices. Invalid metadata is rejected as a whole rather than partially
    persisted.
    """
    allocations = json.loads(row['allocations_json'])
    total = int(row['total_slots'])
    slot_us = int(row['slot_us'])
    if not isinstance(allocations,list) or len(allocations)>2000 or total<=0 or slot_us<=0:
        raise ValueError('invalid schedule dimensions')
    if int(row['superframe_us']) != total*slot_us:
        raise ValueError('slot duration does not fill superframe')
    occupied = {}
    required = {
        'bssid',
        'flow_id',
        'direction',
        'sla_class',
        'start_slot',
        'slots_alloc',
        'slots_used',
        'start_us',
        'len_us'
    }
    for item in allocations:
        if not isinstance(item,dict) or set(item)!=required:
            raise ValueError('invalid allocation shape')
        start=int(item['start_slot']); count=int(item['slots_alloc']); used=int(item['slots_used'])
        if start<0 or count<=0 or not 0<=used<=count or start+count>total:
            raise ValueError('allocation outside superframe')
        if int(item['start_us'])!=start*slot_us or int(item['len_us'])!=count*slot_us:
            raise ValueError('allocation time does not match slots')
        key = item['bssid']
        slots=occupied.setdefault(key,set())
        allocated=set(range(start,start+count))
        if slots & allocated:
            raise ValueError('overlapping allocation on one radio')
        slots.update(allocated)
    return allocations


async def persist_schedule_rows(conn, rows):

    if not rows:
        return 0

    # Avoid processing schedules that already exist.
    existing = {
        (r['site_id'], r['run_id'], r['schedule_ver'])
        for r in await conn.fetch("""
            SELECT v.site_id, v.run_id, v.schedule_ver
            FROM schedule_version v
            JOIN unnest(
                $1::text[],
                $2::text[],
                $3::bigint[]
            ) AS k(site_id, run_id, schedule_ver)
            ON v.site_id = k.site_id
            AND v.run_id = k.run_id
            AND v.schedule_ver = k.schedule_ver
        """,
            [r['site_id'] for r in rows],
            [r['run_id'] for r in rows],
            [int(r['schedule_ver']) for r in rows]
        )
    }

    inserted = 0
    inventory = {}

    for row in reversed(rows):

        site = row['site_id']
        run = row['run_id']
        version = int(row['schedule_ver'])

        key = (site, run, version)

        if key in existing:
            continue

        allocations = validate_snapshot(row)

        if site not in inventory:

            aps = {
                r['bssid']
                for r in await conn.fetch("""
                    SELECT bssid::text AS bssid
                    FROM ap
                    WHERE site_id = $1
                """, site)
            }

            flows = {
                r['flow_id']: r['direction']
                for r in await conn.fetch("""
                    SELECT flow_id, direction
                    FROM flow
                    WHERE site_id = $1
                """, site)
            }

            inventory[site] = (aps, flows)

        aps, flows = inventory[site]

        if any(
            a['bssid'] not in aps
            or flows.get(a['flow_id']) != a['direction']
            for a in allocations
        ):
            raise ValueError(
                f"Unregistered schedule inventory: {key}"
            )

        payload = json.dumps(
            allocations,
            separators=(',', ':')
        )

        result = await conn.execute("""
            INSERT INTO schedule_version (
                schedule_ver,
                run_id,
                site_id,
                computed_at,
                trigger,
                superframe_us,
                slot_us,
                total_slots,
                n_aps,
                n_flows,
                alloc_pct,
                used_pct,
                allocations,
                metadata_bytes
            )
            VALUES (
                $1,$2,$3,$4,$5,$6,$7,
                $8,$9,$10,$11,$12,$13::jsonb,$14
            )
            ON CONFLICT (
                site_id, run_id, schedule_ver
            ) DO NOTHING
        """,
            version,
            run,
            site,
            parse_timestamp(row['time']),
            row['trigger'],
            int(row['superframe_us']),
            int(row['slot_us']),
            int(row['total_slots']),
            int(row['n_aps']),
            int(row['n_flows']),
            float(row['alloc_pct']),
            float(row['used_pct']),
            payload,
            len(payload.encode())
        )

        inserted += int(result == 'INSERT 0 1')
        existing.add(key)

    return inserted


async def sync_schedule_once(pool, influx, replay=False):

    from datetime import datetime, timezone, timedelta
    from app.db import (
        query_influx_window,
        influx_time_filter
    )

    now = datetime.now(timezone.utc)

    frontier = now - timedelta(seconds=5)
    retention_start = now - timedelta(days=7)

    def build_sql(start, end):

        where = influx_time_filter(start, end)

        return (
            "SELECT * FROM schedule_snapshot "
            f"WHERE {where} "
            "ORDER BY time DESC LIMIT 301"
        )

    async with pool.acquire() as conn:
        async with conn.transaction():

            # Prevent concurrent synchronization workers.
            locked = await conn.fetchval(
                'SELECT pg_try_advisory_xact_lock(417392013)'
            )

            if not locked:
                return 0, None

            checkpoint = await conn.fetchval("""
                SELECT covered_until
                FROM sync_checkpoint
                WHERE stream = 'schedule_snapshot'
            """)

            if checkpoint is None:

                if replay:
                    return 0, None

                previous = await conn.fetchval("""
                    SELECT MIN(COALESCE(
                        latest, $1::timestamptz
                    ))
                    FROM (
                        SELECT s.site_id,
                               MAX(v.computed_at) AS latest
                        FROM site s
                        LEFT JOIN schedule_version v
                            ON v.site_id = s.site_id
                        GROUP BY s.site_id
                    ) AS history
                """, retention_start)

                checkpoint = (
                    previous - timedelta(seconds=120)
                    if previous is not None
                    else retention_start
                )

            if replay:

                # Replay only after normal recovery catches up.
                if frontier - checkpoint > timedelta(seconds=15):
                    return 0, checkpoint

                lower = max(
                    retention_start,
                    checkpoint - timedelta(seconds=120)
                )

                upper = min(checkpoint, frontier)

                inserted = 0

                for _ in range(16):

                    if lower >= upper:
                        return inserted, checkpoint

                    rows, covered_end = await query_influx_window(
                        influx,
                        lower,
                        upper,
                        build_sql,
                        max_rows=300
                    )

                    inserted += await persist_schedule_rows(
                        conn, rows
                    )

                    lower = covered_end

                if lower < upper:
                    raise RuntimeError(
                        "Schedule replay exceeded batch limit"
                    )

                return inserted, checkpoint

            # Normal forward synchronization.
            lower = max(checkpoint, retention_start)

            if checkpoint < retention_start:
                logger.warning(
                    "Schedule checkpoint outside retained history"
                )

            if lower >= frontier:
                return 0, checkpoint

            upper = min(
                lower + timedelta(minutes=30),
                frontier
            )

            rows, covered_end = await query_influx_window(
                influx,
                lower,
                upper,
                build_sql,
                max_rows=300
            )

            inserted = await persist_schedule_rows(
                conn, rows
            )

            # Records and checkpoint commit together.
            await conn.execute("""
                INSERT INTO sync_checkpoint (
                    stream, covered_until, updated_at
                )
                VALUES (
                    'schedule_snapshot', $1, NOW()
                )
                ON CONFLICT (stream)
                DO UPDATE SET
                    covered_until = EXCLUDED.covered_until,
                    updated_at = NOW()
            """, covered_end)

            return inserted, covered_end


async def run_schedule_sync(
    pool, influx, stop_event, interval_s=2
):

    logger.info(
        'Schedule metadata worker started with persistent checkpoint'
    )

    loop = asyncio.get_running_loop()
    next_replay = loop.time() + 60

    while not stop_event.is_set():

        try:

            count, cursor = await sync_schedule_once(
                pool, influx
            )

            if count:
                logger.info(
                    'Persisted %s schedule snapshot(s)',
                    count
                )

        except Exception:
            logger.exception(
                'Schedule metadata synchronisation failed'
            )

        if loop.time() >= next_replay:

            try:

                count, _ = await sync_schedule_once(
                    pool, influx, replay=True
                )

                if count:
                    logger.info(
                        'Recovered %s delayed schedule snapshot(s)',
                        count
                    )

            except Exception:
                logger.exception(
                    'Schedule replay failed'
                )

            next_replay = loop.time() + 60

        try:
            await asyncio.wait_for(
                stop_event.wait(),
                interval_s
            )
        except asyncio.TimeoutError:
            pass

    logger.info('Schedule metadata worker stopped')



# === workers/alert_evaluator ===
"""Evaluate only supported threshold rules on bounded telemetry windows."""
import asyncio
import json
import logging
import uuid
from app.db import query_influx

logger=logging.getLogger(__name__)
SUPPORTED = {
    'ap_radio.util_busy_pct': (
        'ap_radio', 'bssid', 'util_busy_pct'
    ),
    'ap_radio.tx_retry_pct': (
        'ap_radio', 'bssid', 'tx_retry_pct'
    ),
    'flow_kpi.sla_state': (
        'flow_kpi', 'flow_id', 'sla_state'
    ),
    'ack_fb.lat_p95_ms': (
        'ack_fb', 'bssid', 'lat_p95_ms'
    ),
    'sta_link.rssi_dbm': (
        'sta_link', 'mac', 'rssi_dbm'
    ),
    'sta_link.tx_retry_pct': (
        'sta_link', 'mac', 'tx_retry_pct'
    ),
}


def triggered(value,operator,threshold):
    if value is None or threshold is None:return False
    return {'>':lambda:value>threshold,'<':lambda:value<threshold,'=':lambda:value==threshold,
            '>=':lambda:value>=threshold,'<=':lambda:value<=threshold}[operator]()


async def evaluate_once(pool,influx):
    from app.api import predicate, now_ms
    # A transaction-level advisory lock coordinates multiple API workers.
    async with pool.acquire() as conn:
        async with conn.transaction():
            if not await conn.fetchval('SELECT pg_try_advisory_xact_lock(417392001)'):
                return 0
            rules=await conn.fetch('SELECT * FROM alert_rule WHERE enabled IS TRUE ORDER BY rule_id')
            sites=await conn.fetch('SELECT site_id FROM site')
            changes=0
            now=now_ms()
            for site in sites:
                sid=site['site_id']
                for rule in rules:
                    spec=SUPPORTED.get(rule['metric'])
                    if not spec or rule['threshold'] is None:continue
                    table,entity,metric=spec
                    span=max(rule['duration_s'],10)*1000
                    where = (
                        predicate(sid, now-span-2000, now)
                        + f" AND {metric} IS NOT NULL"
                    )
                    # min/max over the duration proves sustained conditions; one
                    # sample alone cannot satisfy a 30 or 60 second rule.
                    rows=await query_influx(influx,f'''SELECT {entity} AS entity_id,min(time) AS first_seen,max(time) AS last_seen,
                      min({metric}) AS minimum,max({metric}) AS maximum,
                      last_value({metric} ORDER BY time) AS latest FROM {table} WHERE {where} GROUP BY {entity}''')
                    for r in rows:
                        eid=r['entity_id']; first=r.get('first_seen'); last=r.get('last_seen')
                        from app.api import epoch
                        recent=last is not None and now-epoch(last)<=5000
                        observed=first is not None and epoch(first)<=now-rule['duration_s']*1000
                        value=(r['minimum'] if rule['operator'] in ('>','>=') else
                               r['maximum'] if rule['operator'] in ('<','<=') else
                               r['minimum'] if r['minimum']==r['maximum'] else None)
                        active=await conn.fetchrow('''SELECT * FROM alert WHERE site_id=$1 AND rule_id=$2 AND entity_id=$3
                         AND ended_at IS NULL AND status<>'resolved' FOR UPDATE''',sid,rule['rule_id'],eid)
                        latest_alert=await conn.fetchrow('''SELECT * FROM alert WHERE site_id=$1 AND rule_id=$2 AND entity_id=$3
                          ORDER BY started_at DESC LIMIT 1''',sid,rule['rule_id'],eid)
                        cleared_after_end=False
                        if latest_alert and latest_alert['ended_at']:
                            cleared_after_end=await conn.fetchval('''SELECT EXISTS(SELECT 1 FROM event WHERE site_id=$1 AND type='alert_cleared'
                              AND details->>'alert_id'=$2 AND ts >= $3)''',sid,latest_alert['alert_id'],latest_alert['ended_at'])
                        condition=recent and observed and triggered(value,rule['operator'],float(rule['threshold']))
                        context=json.dumps({'metric':rule['metric'],'value':value,'threshold':float(rule['threshold'])})
                        if condition and not active and latest_alert and latest_alert['status']!='resolved' and latest_alert['ended_at']:
                            # A cleared but manually unresolved condition is the
                            # same lifecycle. Reopen it instead of accumulating
                            # a new open row for every telemetry oscillation.
                            aid=latest_alert['alert_id']
                            await conn.execute('UPDATE alert SET ended_at=NULL,context=$2::jsonb WHERE alert_id=$1',aid,context)
                            await conn.execute('''INSERT INTO event(event_id,site_id,type,severity,entity_type,entity_id,message,details)
                              VALUES($1,$2,'alert_raised',$3,$4,$5,$6,$7::jsonb)''','evt-'+uuid.uuid4().hex,sid,rule['severity'],rule['entity_type'],eid,'Alert condition reoccurred',json.dumps({'alert_id':aid}))
                            changes+=1
                        elif condition and not active and (not latest_alert or (latest_alert['status']=='resolved' and cleared_after_end)):
                            aid='al-'+uuid.uuid4().hex
                            await conn.execute('''INSERT INTO alert(alert_id,site_id,rule_id,source,title,severity,entity_type,entity_id,started_at,context)
                              VALUES($1,$2,$3,'rule',$4,$5,$6,$7,now(),$8::jsonb) ON CONFLICT DO NOTHING''',aid,sid,rule['rule_id'],rule['name'],rule['severity'],rule['entity_type'],eid,context)
                            await conn.execute('''INSERT INTO event(event_id,site_id,type,severity,entity_type,entity_id,message,details)
                              VALUES($1,$2,'alert_raised',$3,$4,$5,$6,$7::jsonb)''','evt-'+uuid.uuid4().hex,sid,rule['severity'],rule['entity_type'],eid,rule['name'],json.dumps({'alert_id':aid}))
                            changes+=1
                        elif latest_alert and recent and not triggered(r.get('latest'),rule['operator'],float(rule['threshold'])) and (active or not cleared_after_end):
                            target=active or latest_alert
                            if active: await conn.execute('UPDATE alert SET ended_at=now() WHERE alert_id=$1',target['alert_id'])
                            await conn.execute('''INSERT INTO event(event_id,site_id,type,severity,entity_type,entity_id,message,details)
                              VALUES($1,$2,'alert_cleared',$3,$4,$5,$6,$7::jsonb)''','evt-'+uuid.uuid4().hex,sid,rule['severity'],rule['entity_type'],eid,'Alert condition cleared',json.dumps({'alert_id':target['alert_id']}))
                            changes+=1
            return changes


async def run_alert_evaluator(pool,influx,stop_event,interval_s=10):
    while not stop_event.is_set():
        try:await evaluate_once(pool,influx)
        except Exception:logger.exception('Alert evaluation failed')
        try:await asyncio.wait_for(stop_event.wait(),interval_s)
        except asyncio.TimeoutError:pass


# === station association lifecycle ===

from datetime import datetime, timezone, timedelta


async def sync_associations_once(pool, influx):

    from app.api import (
        now_ms,
        predicate,
        radio_query,
        observed_memberships
    )

    sites = await pool.fetch(
        "SELECT site_id FROM site ORDER BY site_id"
    )

    for item in sites:

        site = item['site_id']

        inventory = await pool.fetch("""
            SELECT bssid::text AS bssid,
                   base_mac::text AS base_mac
            FROM ap
            WHERE site_id=$1
              AND retired_at IS NULL
        """, site)

        devices = {
            r['bssid']: r['base_mac']
            for r in inventory
        }

        now = now_ms()

        try:
            reports = await query_influx(
                influx,
                radio_query(
                    predicate(site, now-10000, now)
                )
            )

        except Exception:
            logger.warning(
                'Association telemetry unavailable: %s',
                site
            )
            reports = []

        now = now_ms()

        memberships, ambiguous, _, complete, report_times = (
            observed_memberships(reports, devices, now)
        )

        observed_at = datetime.fromtimestamp(
            now / 1000, timezone.utc
        )

        async with pool.acquire() as conn:
            async with conn.transaction():

                if not await conn.fetchval(
                    'SELECT pg_try_advisory_xact_lock(417392012)'
                ):
                    continue

                clients = await conn.fetch("""
                    SELECT mac::text AS mac
                    FROM client
                    WHERE site_id=$1
                """, site)

                previous = {
                    r['mac']: r
                    for r in await conn.fetch("""
                        SELECT status,
                               mac::text AS mac,
                               bssid::text AS bssid,
                               base_mac::text AS base_mac,
                               observed_since,
                               last_confirmed_at,
                               checked_at
                        FROM client_association_state
                        WHERE site_id=$1
                    """, site)
                }

                updates = []
                events = []

                def event(mac, kind, message, details, when):

                    events.append((
                        'evt-' + uuid.uuid4().hex,
                        site,
                        when,
                        kind,
                        mac,
                        message,
                        json.dumps({
                            'source': 'association_snapshot',
                            'timestamp_kind': 'observed',
                            **details
                        })
                    ))

                for client in clients:

                    mac = client['mac']
                    old = previous.get(mac)

                    if old and old['checked_at'] >= observed_at:
                        continue

                    before = old['status'] if old else 'Unknown'
                    old_bssid = old['bssid'] if old else None
                    old_base = old['base_mac'] if old else None

                    # Do not claim continuous observation
                    # across an interruption of the worker.
                    if (
                        old
                        and before != 'Unknown'
                        and observed_at - old['checked_at']
                            > timedelta(seconds=3)
                    ):

                        event(
                            mac,
                            'association_unknown',
                            'Association observation interrupted',
                            {
                                'from_bssid': old_bssid,
                                'from_base_mac': old_base
                            },
                            old['checked_at']
                                + timedelta(seconds=3)
                        )

                        before = 'Unknown'

                    bssid = memberships.get(mac)
                    base = devices.get(bssid)

                    if bssid is not None:
                        current = 'Connected'
                        evidence = report_times[bssid]

                    elif complete and mac not in ambiguous:
                        current = 'Disconnected'
                        evidence = min(report_times.values())

                    else:
                        current = 'Unknown'
                        evidence = None

                    last_confirmed = (
                        datetime.fromtimestamp(
                            evidence / 1000, timezone.utc
                        )
                        if evidence is not None
                        else old['last_confirmed_at'] if old
                        else None
                    )

                    same = (
                        current == before
                        and (
                            current != 'Connected'
                            or bssid == old_bssid
                        )
                    )

                    observed_since = None

                    if current == 'Connected':

                        observed_since = (
                            old['observed_since']
                            if same and old
                            else observed_at
                        )

                    details = {
                        'status': current,
                        'bssid': bssid,
                        'base_mac': base,
                        'from_bssid': old_bssid,
                        'from_base_mac': old_base,
                        'to_bssid': bssid,
                        'to_base_mac': base,
                        'sample_time': evidence
                    }

                    if not same:

                        if current == 'Unknown':

                            event(
                                mac,
                                'association_unknown',
                                'Association could not be confirmed',
                                details,
                                observed_at
                            )

                        elif (
                            before == 'Connected'
                            and current == 'Connected'
                        ):

                            event(
                                mac,
                                'roam',
                                'BSSID change observed',
                                details,
                                observed_at
                            )

                        elif (
                            before == 'Connected'
                            and current == 'Disconnected'
                        ):

                            event(
                                mac,
                                'disassociation',
                                'Station absence observed',
                                details,
                                observed_at
                            )

                        elif (
                            before == 'Disconnected'
                            and current == 'Connected'
                        ):

                            event(
                                mac,
                                'association',
                                'Station association observed',
                                details,
                                observed_at
                            )

                        else:

                            event(
                                mac,
                                'association_observed',
                                'Station state observed',
                                details,
                                observed_at
                            )

                    updates.append((
                        site, mac, current,
                        bssid, base,
                        observed_since,
                        last_confirmed,
                        observed_at
                    ))

                await conn.executemany("""
                    INSERT INTO client_association_state (
                        site_id, mac, status,
                        bssid, base_mac,
                        observed_since,
                        last_confirmed_at,
                        checked_at
                    )
                    VALUES (
                        $1, $2::text::macaddr, $3,
                        $4::text::macaddr,
                        $5::text::macaddr,
                        $6, $7, $8
                    )
                    ON CONFLICT (site_id, mac)
                    DO UPDATE SET
                        status = EXCLUDED.status,
                        bssid = EXCLUDED.bssid,
                        base_mac = EXCLUDED.base_mac,
                        observed_since = EXCLUDED.observed_since,
                        last_confirmed_at = EXCLUDED.last_confirmed_at,
                        checked_at = EXCLUDED.checked_at
                """, updates)

                await conn.executemany("""
                    INSERT INTO event (
                        event_id, site_id, ts, type,
                        severity, entity_type,
                        entity_id, message, details
                    )
                    VALUES (
                        $1,$2,$3,$4,'info','client',
                        $5,$6,$7::jsonb
                    )
                """, events)


async def run_association_sync(
    pool, influx, stop_event, interval_s=1
):

    logger.info('Association lifecycle worker started')

    while not stop_event.is_set():

        try:
            await sync_associations_once(pool, influx)

        except Exception:
            logger.exception(
                'Association lifecycle synchronisation failed'
            )

        try:
            await asyncio.wait_for(
                stop_event.wait(),
                timeout=interval_s
            )

        except asyncio.TimeoutError:
            pass

    logger.info('Association lifecycle worker stopped')
