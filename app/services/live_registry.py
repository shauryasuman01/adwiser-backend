"""Allow only known read-only Monitor routes; match the browser's URLSearchParams."""
import re
from urllib.parse import parse_qsl, quote_plus, unquote, urlsplit

BASE = '/api/v1/adwiser'
QUERY = {'site', 'range', 'from', 'to', 'version'}
ROUTE = re.compile(r'/(?:overview|scheduler|alerts|(?:aps|clients|flows)(?:/[A-Za-z0-9._:-]{1,100})?)\Z')


def form_encode(value):
    return quote_plus(value, safe='*').replace('~', '%7E')


def canonical_path(raw):
    if not isinstance(raw, str) or len(raw) > 300 or not raw.startswith('/') or raw.startswith('//'):
        return None
    if any(ord(c) < 32 or ord(c) == 127 for c in raw) or '\\' in raw or '#' in raw:
        return None
    try:
        parts = urlsplit(raw)
        decoded = unquote(parts.path, errors='strict')
        if parts.netloc or parts.scheme or not ROUTE.fullmatch(decoded):
            return None
        if decoded.count('/') != parts.path.count('/') or any(p in ('.', '..') for p in decoded.split('/')):
            return None
        if '%' in parts.path and not re.fullmatch(r'(?:[A-Za-z0-9/._:-]|%[0-9A-Fa-f]{2})+', parts.path):
            return None
        params = parse_qsl(parts.query, keep_blank_values=True, max_num_fields=5, errors='strict')
        keys = [k for k, _ in params]
        if len(set(keys)) != len(keys) or set(keys) - QUERY:
            return None
        if 'version' in keys and decoded != '/scheduler':
            return None
        query = '&'.join(f'{form_encode(k)}={form_encode(v)}' for k, v in sorted(params))
        return parts.path + ('?' + query if query else '')
    except (ValueError, UnicodeError):
        return None


def interval_seconds(path, permissions, normal_ms=5000, fast_ms=1000):
    params = dict(parse_qsl(urlsplit(path).query))
    return (fast_ms if params.get('range', 'live') == 'live' and 'resolution.1s' in permissions else normal_ms) / 1000
