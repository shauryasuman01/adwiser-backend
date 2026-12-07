"""List currently associated stations, including idle clients."""

import asyncio
import json
import logging
import operator

from fastapi import APIRouter, Depends, Request
from app.database.influx import query_influx
from app.middleware.auth import AuthError, require_user
from app.services.monitor import scope, envelope
from app.routes.overview import now_ms, epoch, number, predicate
from app.routes.aps import mac_view, rate, radio_query, association_map


router = APIRouter(prefix='/api/v1/adwiser', tags=['Monitor'])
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
        'name': c.get('hostname') or c.get('label') or mac,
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
        'connectedSince': None,

        'signal': (
            'warn' if weak
            else 'neutral' if rssi is None and retry is None
            else 'good'
        )
    }


@router.get('/clients')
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
    memberships = association_map(associations, now)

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
            AND mac::text=ANY($2::text[])
    ''', site, list(memberships))

    clients = {
        r['mac']: dict(r)
        for r in inventory
    }

    rows = [
        client_row(
            clients.get(mac, {}),
            mac,
            bssid,
            link_map.get(mac, {}),
            flow_counts.get(mac, 0),
            rules,
            permissions
        )
        for mac, bssid in sorted(memberships.items())
    ]

    # Determine how many BSSIDs have valid association reports.
    fresh_bssids = set()

    for r in associations:

        seen = epoch(r.get('time'))

        if seen is None or not 0 <= now-seen <= FRESH_MS:
            continue

        try:

            macs = json.loads(r['associated_macs_json'])

            if (
                type(r.get('oper_up')) is bool
                and isinstance(macs, list)
                and len(macs) == r.get('n_clients')
                and all(isinstance(m, str) for m in macs)
                and len(set(macs)) == len(macs)
                and (r['oper_up'] or not macs)
            ):
                fresh_bssids.add(r['bssid'])

        except (KeyError, TypeError, ValueError):
            continue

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
            'complete': bool(aps) and aps <= fresh_bssids
        }
    })