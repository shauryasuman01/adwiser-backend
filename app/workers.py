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


async def sync_schedule_once(pool, influx, after=None):
    """Persist new snapshots and return ``(insert_count, newest_timestamp)``.

    The first call reads a bounded recovery window. Later calls use the last
    observed Influx timestamp, avoiding repeated transfer and JSON decoding of
    the large allocation payloads.
    """
    condition = ''
    if after is not None:
        value = after.isoformat().replace('+00:00', 'Z').replace("'", "''")
        condition = f" WHERE time > timestamp '{value}'"
    rows = await query_influx(
        influx, f'SELECT * FROM schedule_snapshot{condition} ORDER BY time DESC LIMIT 300')
    inserted = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            inventory={}
            for row in reversed(rows):
                allocations = validate_snapshot(row)
                site=row['site_id']
                if site not in inventory:
                    aps = {
                        r['bssid']
                        for r in await conn.fetch(
                            '''SELECT bssid::text AS bssid
                               FROM ap
                               WHERE site_id=$1
                               AND retired_at IS NULL''',
                            site
                        )
                    }

                    flows = {
                        r['flow_id']: r['direction']
                        for r in await conn.fetch(
                            '''SELECT flow_id, direction
                               FROM flow
                               WHERE site_id=$1
                               AND retired_at IS NULL''',
                            site
                        )
                    }

                    inventory[site] = (aps, flows)

                aps, flows = inventory[site]

                if any(
                    a['bssid'] not in aps
                    or flows.get(a['flow_id']) != a['direction']
                    for a in allocations
                ):
                    logger.warning(
                        'Schedule references unregistered inventory: %s',
                        site
                    )
                    return inserted, after
                payload=json.dumps(allocations,separators=(',',':'))
                result=await conn.execute('''INSERT INTO schedule_version(
                  schedule_ver,run_id,site_id,computed_at,trigger,superframe_us,slot_us,total_slots,
                  n_aps,n_flows,alloc_pct,used_pct,allocations,metadata_bytes)
                  VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb,$14)
                  ON CONFLICT(site_id,run_id,schedule_ver) DO NOTHING''',
                  int(row['schedule_ver']),row['run_id'],site,parse_timestamp(row['time']),row['trigger'],
                  int(row['superframe_us']),int(row['slot_us']),int(row['total_slots']),int(row['n_aps']),
                  int(row['n_flows']),float(row['alloc_pct']),float(row['used_pct']),payload,len(payload.encode()))
                inserted += result.endswith('1')
    newest = max((parse_timestamp(row['time']) for row in rows), default=after)
    return inserted, newest


async def run_schedule_sync(pool,influx,stop_event,interval_s=2):
    """Periodically copy new sampled snapshots until shutdown."""
    logger.info('Schedule metadata worker started')
    cursor = None
    while not stop_event.is_set():
        try:
            count,cursor=await sync_schedule_once(pool,influx,cursor)
            if count: logger.info('Persisted %s schedule snapshot(s)',count)
        except Exception:
            logger.exception('Schedule metadata synchronisation failed')
        try: await asyncio.wait_for(stop_event.wait(),interval_s)
        except asyncio.TimeoutError: pass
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
