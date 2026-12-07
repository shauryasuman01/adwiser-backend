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