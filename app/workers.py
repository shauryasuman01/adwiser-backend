# === workers/inventory_sync ===
import asyncio
import json
import logging
import math
import uuid
from datetime import datetime, timezone, timedelta

from app.db import (
    get_inventory, register_inventory, query_influx,
    query_influx_windows, influx_time_filter
)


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


# === schedule snapshot validation ===

def validate_snapshot(row):
    """Validate schedule dimensions and non-overlap on each BSSID.

    Detailed snapshots remain in InfluxDB. This function only validates
    the snapshot selected by the Scheduler API.
    """
    allocations = json.loads(row['allocations_json'])
    total = int(row['total_slots'])
    slot_us = int(row['slot_us'])

    if (
        not isinstance(allocations, list)
        or len(allocations) > 2000
        or total <= 0
        or slot_us <= 0
    ):
        raise ValueError('invalid schedule dimensions')

    if int(row['superframe_us']) != total*slot_us:
        raise ValueError('slot duration does not fill superframe')

    required = {
        'bssid', 'flow_id', 'direction', 'sla_class',
        'start_slot', 'slots_alloc', 'slots_used',
        'start_us', 'len_us'
    }

    intervals = {}

    for item in allocations:
        if not isinstance(item, dict) or set(item) != required:
            raise ValueError('invalid allocation shape')

        start = int(item['start_slot'])
        count = int(item['slots_alloc'])
        used = int(item['slots_used'])

        if (
            start < 0
            or count <= 0
            or not 0 <= used <= count
            or start + count > total
        ):
            raise ValueError('allocation outside superframe')

        if (
            int(item['start_us']) != start*slot_us
            or int(item['len_us']) != count*slot_us
        ):
            raise ValueError('allocation time does not match slots')

        intervals.setdefault(item['bssid'], []).append(
            (start, start + count)
        )

    # Avoid constructing one Python set entry for every allocated slot.
    for occupied in intervals.values():
        end = 0
        for lower, upper in sorted(occupied):
            if lower < end:
                raise ValueError('overlapping allocation on one radio')
            end = upper

    return allocations


# === workers/alert_evaluator ===
# Evaluate only supported threshold rules on bounded telemetry windows.
# A two-second observation gap is a conservative initial tolerance,
# not proof of continuous packet-level measurement.
ALERT_MAX_GAP_MS = 2000
ALERT_MAX_DURATION_S = 3600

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


def triggered(value, operator, threshold):
    if value is None or threshold is None:
        return False

    try:
        value = float(value)
        threshold = float(threshold)
    except (TypeError, ValueError, OverflowError):
        return False

    if not math.isfinite(value) or not math.isfinite(threshold):
        return False

    return {
        '>': lambda: value > threshold,
        '<': lambda: value < threshold,
        '=': lambda: value == threshold,
        '>=': lambda: value >= threshold,
        '<=': lambda: value <= threshold
    }[operator]()


async def alert_observations(influx, site, rule):
    """Find the trailing observed violation streak per entity.

    Every accepted one-second bucket must contain only violations.
    Missing observations or a nonviolating bucket break the streak.
    A mixed bucket can start a new streak at its latest sample only.
    """
    from app.api import epoch, literal, now_ms

    spec = SUPPORTED[rule['metric']]
    table, entity, metric = spec
    duration = int(rule['duration_s'])
    operator = rule['operator']
    threshold = float(rule['threshold'])

    end_ms = now_ms()
    start_ms = end_ms - (
        max(duration, 1)*1000 + 2*ALERT_MAX_GAP_MS
    )

    def build_sql(lower, upper):
        where = (
            f"site_id={literal(site)} AND "
            f"{influx_time_filter(lower, upper)} "
            f"AND {metric} IS NOT NULL"
        )

        return f"""
            SELECT
                {entity} AS entity_id,
                date_bin(INTERVAL '1 seconds', time) AS bucket,
                min(time) AS first_seen,
                max(time) AS last_seen,
                min({metric}) AS minimum,
                max({metric}) AS maximum,
                last_value({metric} ORDER BY time) AS latest
            FROM {table}
            WHERE {where}
            GROUP BY entity_id, bucket
            ORDER BY bucket, entity_id
            LIMIT 20001
        """

    states = {}

    async for rows, _, _ in query_influx_windows(
        influx,
        datetime.fromtimestamp(start_ms/1000, timezone.utc),
        datetime.fromtimestamp(end_ms/1000, timezone.utc),
        build_sql,
        span=timedelta(seconds=60),
        max_rows=20000
    ):
        for row in rows:
            eid = row['entity_id']
            first = epoch(row['first_seen'])
            last = epoch(row['last_seen'])

            if first is None or last is None or first > last:
                raise RuntimeError('Invalid alert observation interval')

            if eid not in states:
                if len(states) >= 100000:
                    raise RuntimeError('Alert entity budget exceeded')
                states[eid] = {
                    'since': None, 'last': None, 'latest': None
                }

            state = states[eid]

            all_violate = (
                triggered(row['minimum'], operator, threshold)
                and triggered(row['maximum'], operator, threshold)
            )
            latest_violates = triggered(
                row['latest'], operator, threshold
            )

            if all_violate and latest_violates:
                if (
                    state['since'] is None
                    or state['last'] is None
                    or first - state['last'] > ALERT_MAX_GAP_MS
                ):
                    state['since'] = first

            elif latest_violates:
                # The exact beginning inside a mixed bucket is unknown.
                state['since'] = last

            else:
                state['since'] = None

            state['last'] = last
            state['latest'] = row['latest']

    return states


async def evaluate_once(pool, influx):
    from app.api import now_ms

    rules = await pool.fetch(
        'SELECT * FROM alert_rule WHERE enabled IS TRUE ORDER BY rule_id'
    )
    sites = await pool.fetch('SELECT site_id FROM site ORDER BY site_id')
    changes = 0

    for site in sites:
        sid = site['site_id']

        for rule in rules:
            if (
                rule['metric'] not in SUPPORTED
                or rule['threshold'] is None
            ):
                continue

            if rule['duration_s'] > ALERT_MAX_DURATION_S:
                logger.warning(
                    'Alert duration exceeds evaluation budget: %s',
                    rule['rule_id']
                )
                continue

            try:
                # Do not hold a PostgreSQL transaction during InfluxDB I/O.
                observations = await alert_observations(influx, sid, rule)
            except Exception:
                logger.exception(
                    'Alert telemetry query failed: site=%s rule=%s',
                    sid, rule['rule_id']
                )
                continue

            if not observations:
                continue

            async with pool.acquire() as conn:
                async with conn.transaction():
                    if not await conn.fetchval(
                        'SELECT pg_try_advisory_xact_lock(417392001)'
                    ):
                        continue

                    # A rule may have been edited while telemetry was read.
                    current_rule = await conn.fetchrow(
                        'SELECT * FROM alert_rule WHERE rule_id=$1 FOR SHARE',
                        rule['rule_id']
                    )

                    if current_rule is None or dict(current_rule) != dict(rule):
                        continue

                    now = now_ms()
                    threshold = float(rule['threshold'])
                    operator = rule['operator']

                    for eid, observation in observations.items():
                        last = observation['last']
                        since = observation['since']
                        value = observation['latest']

                        recent = (
                            last is not None
                            and 0 <= now-last <= ALERT_MAX_GAP_MS
                        )

                        if not recent:
                            # Missing telemetry cannot clear or raise alerts.
                            continue

                        violation = triggered(value, operator, threshold)
                        condition = (
                            violation and since is not None
                            and last-since >= rule['duration_s']*1000
                        )

                        if violation and not condition:
                            continue

                        active = await conn.fetchrow("""
                            SELECT * FROM alert
                            WHERE site_id=$1 AND rule_id=$2
                              AND entity_id=$3 AND entity_type=$4
                              AND ended_at IS NULL AND status<>'resolved'
                            FOR UPDATE
                        """, sid, rule['rule_id'], eid, rule['entity_type'])

                        if condition and active:
                            continue

                        latest_alert = await conn.fetchrow("""
                            SELECT * FROM alert
                            WHERE site_id=$1 AND rule_id=$2
                              AND entity_id=$3 AND entity_type=$4
                            ORDER BY started_at DESC, alert_id DESC
                            LIMIT 1
                            FOR UPDATE
                        """, sid, rule['rule_id'], eid, rule['entity_type'])

                        # Do not act on observations older than a newer
                        # lifecycle change committed during the query.
                        if latest_alert:
                            boundary = max(
                                (
                                    t for t in (
                                        latest_alert['started_at'],
                                        latest_alert['ended_at'],
                                        latest_alert['resolved_at']
                                    ) if t is not None
                                ),
                                default=None
                            )

                            if (
                                boundary is not None
                                and boundary.timestamp()*1000 > last
                            ):
                                continue

                        cleared_after_end = False

                        if latest_alert and latest_alert['ended_at']:
                            cleared_after_end = await conn.fetchval("""
                                SELECT EXISTS(
                                    SELECT 1 FROM event
                                    WHERE site_id=$1
                                      AND type='alert_cleared'
                                      AND details->>'alert_id'=$2
                                      AND ts >= $3
                                )
                            """, sid, latest_alert['alert_id'],
                                latest_alert['ended_at'])

                        context = json.dumps({
                            'metric': rule['metric'],
                            'value': value,
                            'threshold': threshold,
                            'observation_since_ms': since,
                            'observation_last_ms': last
                        })

                        event_type = None
                        message = None
                        aid = None

                        if condition and not active:
                            if (
                                latest_alert
                                and latest_alert['status'] != 'resolved'
                                and latest_alert['ended_at']
                            ):
                                aid = latest_alert['alert_id']
                                await conn.execute("""
                                    UPDATE alert
                                    SET ended_at=NULL, context=$2::jsonb
                                    WHERE alert_id=$1
                                """, aid, context)
                                event_type = 'alert_raised'
                                message = 'Alert condition reoccurred'

                            elif not latest_alert or (
                                latest_alert['status'] == 'resolved'
                                and cleared_after_end
                            ):
                                aid = 'al-'+uuid.uuid4().hex
                                inserted = await conn.fetchval("""
                                    INSERT INTO alert(
                                        alert_id,site_id,rule_id,source,
                                        title,severity,entity_type,entity_id,
                                        started_at,context
                                    )
                                    VALUES(
                                        $1,$2,$3,'rule',$4,$5,$6,$7,
                                        now(),$8::jsonb
                                    )
                                    ON CONFLICT DO NOTHING
                                    RETURNING alert_id
                                """, aid, sid, rule['rule_id'],
                                    rule['name'], rule['severity'],
                                    rule['entity_type'], eid, context)

                                if inserted is not None:
                                    event_type = 'alert_raised'
                                    message = rule['name']

                        elif (
                            not violation
                            and latest_alert
                            and (active or not cleared_after_end)
                        ):
                            target = active or latest_alert
                            aid = target['alert_id']

                            if active:
                                await conn.execute("""
                                    UPDATE alert SET ended_at=now()
                                    WHERE alert_id=$1
                                """, aid)

                            event_type = 'alert_cleared'
                            message = 'Alert condition cleared'

                        if event_type is not None:
                            await conn.execute("""
                                INSERT INTO event(
                                    event_id,site_id,type,severity,
                                    entity_type,entity_id,message,details
                                )
                                VALUES($1,$2,$3,$4,$5,$6,$7,$8::jsonb)
                            """, 'evt-'+uuid.uuid4().hex, sid,
                                event_type, rule['severity'],
                                rule['entity_type'], eid, message,
                                json.dumps({'alert_id': aid}))
                            changes += 1

    return changes


async def run_alert_evaluator(pool,influx,stop_event,interval_s=10):
    if interval_s <= 0:
        raise ValueError('Invalid alert evaluation interval')
    while not stop_event.is_set():
        try:await evaluate_once(pool,influx)
        except Exception:logger.exception('Alert evaluation failed')
        try:await asyncio.wait_for(stop_event.wait(),interval_s)
        except asyncio.TimeoutError:pass


# === station association lifecycle ===

# Known state timestamps are consumed by APIs with a three-second
# freshness check. Keep routine writes below that threshold.
ASSOCIATION_REFRESH = timedelta(milliseconds=1500)
UNKNOWN_REFRESH = timedelta(seconds=10)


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
                    interrupted = False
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
                        interrupted = True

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

                    if old and old['last_confirmed_at'] is not None:
                        last_confirmed = max(
                            t for t in (
                                last_confirmed, old['last_confirmed_at']
                            ) if t is not None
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

                    refresh = (
                        UNKNOWN_REFRESH
                        if current == 'Unknown' else ASSOCIATION_REFRESH
                    )

                    if (
                        old and same and not interrupted
                        and base == old_base
                        and observed_at - old['checked_at'] < refresh
                    ):
                        continue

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
                    WHERE client_association_state.checked_at
                        < EXCLUDED.checked_at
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

    if interval_s <= 0:
        raise ValueError('Invalid association interval')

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