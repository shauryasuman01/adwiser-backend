# === services/session.py ===
import hashlib
import secrets
import re


COOKIE_NAME = "adw_session"
SESSION_DURATION = 43200
SESSION_TOKEN_PATTERN = re.compile(r'[A-Za-z0-9_-]{43}\Z')

PERMISSIONS = [
    "scheduler.view",
    "details.engineering",
    "mac.full",
    "resolution.1s",
    "alerts.acknowledge",
    "alerts.resolve",
    "notes.add",
    "export.csv",
    "admin.manage"
]


def hash_token(token):

    return hashlib.sha256(
        token.encode("utf-8")
    ).hexdigest()


async def create_session(conn, user):

    token = secrets.token_urlsafe(32)

    await conn.execute("""
        INSERT INTO user_session (
            token_hash,
            user_id,
            session_version,
            expires_at
        )
        VALUES (
            $1, $2, $3,
            NOW() + ($4::integer * INTERVAL '1 second')
        )
    """,
        hash_token(token),
        user["user_id"],
        user["session_version"],
        SESSION_DURATION
    )

    return token


async def get_current_user(request):

    token = request.cookies.get(COOKIE_NAME)

    if not token or not SESSION_TOKEN_PATTERN.fullmatch(token):
        return None

    pool = request.app.state.pg_pool

    return await pool.fetchrow("""
        SELECT u.*
        FROM app_user u
        JOIN user_session s
            ON u.user_id = s.user_id
        WHERE s.token_hash = $1
          AND s.expires_at > NOW()
          AND u.active = TRUE
          AND u.session_version = s.session_version
    """, hash_token(token))


async def delete_session(pool, token):

    if token and SESSION_TOKEN_PATTERN.fullmatch(token):
        await pool.execute("""
            DELETE FROM user_session
            WHERE token_hash = $1
        """, hash_token(token))


def epoch_ms(value):

    if value is None:
        return None

    return int(value.timestamp() * 1000)


async def session_response(pool, user):

    if user is None:
        public_user = None
        permissions = []

    else:

        public_user = {
            "userId": user["user_id"],
            "name": user["name"],
            "email": user["email"],
            "role": user["role"],
            "active": user["active"],
            "createdAt": epoch_ms(user["created_at"]),
            "lastLoginAt": epoch_ms(user["last_login_at"])
        }

        if user["role"] == "superadmin":

            permissions = PERMISSIONS.copy()

        else:

            rows = await pool.fetch("""
                SELECT permission
                FROM role_permission
                WHERE role = $1
                ORDER BY permission
            """, user["role"])

            permissions = [
                row["permission"]
                for row in rows
                if row["permission"] in PERMISSIONS
                and row["permission"] != "admin.manage"
            ]

    return {
        "user": public_user,
        "permissions": permissions,
        "demoAccounts": [],
        "demoPassword": None
    }


# === utils/passwords.py ===
from argon2 import PasswordHasher
from argon2.exceptions import (
    VerificationError,
    InvalidHashError
)


hasher = PasswordHasher()


def hash_password(password: str) -> str:

    return hasher.hash(password)


def verify_password(
    password: str,
    password_hash: str
) -> bool:

    try:
        return hasher.verify(
            password_hash,
            password
        )

    except (VerificationError, InvalidHashError):
        return False


# === middleware/auth.py ===
import uuid

from fastapi import Depends, Request
from fastapi.responses import JSONResponse



class AuthError(Exception):

    def __init__(self, status, code, message):

        self.status = status
        self.code = code
        self.message = message

        super().__init__(message)


async def auth_error_handler(
    request: Request,
    exc: AuthError
):

    return JSONResponse(
        status_code=exc.status,
        headers={"Cache-Control": "no-store"},
        content={
            "error": {
                "code": exc.code,
                "message": exc.message,
                "requestId": str(uuid.uuid4()),
                "retryable": exc.status in (429, 502, 503)
            }
        }
    )


async def require_user(request: Request):

    user = await get_current_user(request)

    if user is None:

        raise AuthError(
            401,
            "UNAUTHENTICATED",
            "Sign in to continue."
        )

    return user


def require_permission(permission: str):

    if permission not in PERMISSIONS:

        raise ValueError(
            f"Unknown permission: {permission}"
        )

    async def check_permission(
        request: Request,
        user=Depends(require_user)
    ):

        if user["role"] == "superadmin":
            return user

        # Account and role administration is reserved for Super Admin.
        if permission == "admin.manage":
            raise AuthError(
                403, "FORBIDDEN", "Insufficient permission."
            )

        pool = request.app.state.pg_pool

        allowed = await pool.fetchval("""
            SELECT EXISTS (
                SELECT 1
                FROM role_permission
                WHERE role = $1
                  AND permission = $2
            )
        """,
            user["role"],
            permission
        )

        if not allowed:

            raise AuthError(
                403,
                "FORBIDDEN",
                "Insufficient permission."
            )

        return user

    return check_permission


# === routes/auth.py ===
import asyncio
import json
import os
import uuid
import ipaddress

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse




router = APIRouter(
    prefix="/api/v1/adwiser",
    tags=["Authentication"]
)

# Preserve HTTP development. Use TLS and SESSION_COOKIE_SECURE=true
# (or NODE_ENV=production) for deployment.
SECURE_COOKIE = (
    os.getenv("NODE_ENV", "").strip().lower() == "production"
    or os.getenv("SESSION_COOKIE_SECURE", "").strip().lower()
    in {"1", "true", "yes", "on"}
)

DUMMY_HASH = hash_password(uuid.uuid4().hex)

PASSWORD_LIMIT = asyncio.Semaphore(2)


async def bounded_password_work(function, *args):
    """Share the limit across login and account password hashing.

    Cancelling an HTTP request cannot stop an executing Argon2 thread.
    Keep the slot occupied until the thread finishes.
    """
    await PASSWORD_LIMIT.acquire()

    try:
        task = asyncio.create_task(
            asyncio.to_thread(function, *args)
        )
    except BaseException:
        PASSWORD_LIMIT.release()
        raise

    def completed(done):
        PASSWORD_LIMIT.release()
        if not done.cancelled():
            done.exception()

    task.add_done_callback(completed)
    return await asyncio.shield(task)


def error_response(status, code, message):

    return JSONResponse(
        status_code=status,
        headers={"Cache-Control": "no-store"},
        content={
            "error": {
                "code": code,
                "message": message,
                "requestId": str(uuid.uuid4()),
                "retryable": status == 429
            }
        }
    )


@router.post("/session")
async def login(request: Request):

    try:
        content_type = request.headers.get(
            "content-type", ""
        ).split(";")[0].strip().lower()

        if content_type != "application/json":
            raise ValueError("Expected JSON")

        raw = bytearray()

        async for chunk in request.stream():
            if len(raw) + len(chunk) > 8192:
                raise ValueError("Request too large")

            raw.extend(chunk)

        body = json.loads(raw)

        if not isinstance(body, dict):
            raise ValueError("Invalid body")

        if set(body) != {"email", "password"}:
            raise ValueError("Invalid fields")

        if not isinstance(body["email"], str):
            raise ValueError("Invalid email")

        email = body["email"].strip().lower()
        password = body["password"]

        if (
            not email
            or len(email) > 254
            or not isinstance(password, str)
            or not 1 <= len(password) <= 200
        ):
            raise ValueError("Invalid credentials")

    except (ValueError, TypeError, AttributeError):

        return error_response(
            400,
            "INVALID_REQUEST",
            "Email and password are required."
        )

    pool = request.app.state.pg_pool
    address = request.client.host if request.client else 'unknown'
    trusted = {s.strip() for s in os.getenv('TRUSTED_PROXY_IPS','').split(',') if s.strip()}
    if address in trusted and request.headers.get('x-real-ip'):
        try:address = str(ipaddress.ip_address(request.headers['x-real-ip']))
        except ValueError:pass
    async with pool.acquire() as conn, conn.transaction():
        # Serialize checks and inserts for both email and client address.
        await conn.execute('SELECT pg_advisory_xact_lock(7241,hashtext($1))',address)
        await conn.execute('SELECT pg_advisory_xact_lock(7242,hashtext($1))',email)
        await conn.execute("DELETE FROM login_failure WHERE ts < now() - interval '10 minutes'")
        failures = await conn.fetchrow('''SELECT
          (SELECT count(*) FROM login_failure WHERE email=$1 AND ts>now()-interval '1 minute') AS email_count,
          (SELECT count(*) FROM login_failure WHERE address=$2 AND ts>now()-interval '10 minutes') AS address_count''',email,address)
        if failures['email_count'] >= 5 or failures['address_count'] >= 20:
            return error_response(429,'RATE_LIMITED','Too many sign-in attempts. Try again later.')
        user = await conn.fetchrow('SELECT * FROM app_user WHERE LOWER(email)=$1',email)
        valid = await bounded_password_work(
            verify_password, password,
            user['password_hash'] if user else DUMMY_HASH
        )
        if not user or not valid:
            await conn.execute('INSERT INTO login_failure(email,address) VALUES($1,$2)',email,address)
            return error_response(401,'INVALID_CREDENTIALS','Email or password is incorrect.')
        if not user['active']:
            return error_response(403,'ACCOUNT_DISABLED','This account is disabled.')
        fresh = await conn.fetchrow("""
                UPDATE app_user
                SET last_login_at = NOW()
                WHERE user_id = $1
                  AND active = TRUE
                  AND password_hash = $2
                  AND session_version = $3
                RETURNING *
            """,user['user_id'],user['password_hash'],user['session_version'])
        if fresh is None:
            return error_response(401,'INVALID_CREDENTIALS','Please sign in again.')
        # Remove expired sessions for this account only.
        await conn.execute("""
            DELETE FROM user_session
            WHERE user_id=$1 AND expires_at<=now()
        """, fresh['user_id'])

        token = await create_session(conn, fresh)

    response = JSONResponse(
        content=await session_response(pool, fresh),
        headers={"Cache-Control": "no-store"}
    )

    response.set_cookie(
        key=COOKIE_NAME,
        value=token,
        max_age=SESSION_DURATION,
        httponly=True,
        secure=SECURE_COOKIE,
        samesite="strict",
        path="/api/v1"
    )

    return response


@router.get("/session")
async def current_session(request: Request):

    pool = request.app.state.pg_pool

    user = await get_current_user(request)

    return JSONResponse(
        content=await session_response(pool, user),
        headers={"Cache-Control": "no-store"}
    )


@router.delete("/session")
async def logout(request: Request):

    pool = request.app.state.pg_pool

    user = await get_current_user(request)

    if user is None:

        return error_response(
            401,
            "UNAUTHENTICATED",
            "Sign in to continue."
        )

    await delete_session(
        pool,
        request.cookies.get(COOKIE_NAME)
    )

    response = JSONResponse(
        content=await session_response(pool, None),
        headers={"Cache-Control": "no-store"}
    )

    response.delete_cookie(
        key=COOKIE_NAME,
        path="/api/v1",
        httponly=True,
        secure=SECURE_COOKIE,
        samesite="strict"
    )

    return response


# === routes/admin.py ===
"""Account and role administration, using the existing dashboard contract."""
import asyncio
import json
import re
import time
import uuid
import math

import asyncpg
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse


admin_router = APIRouter(prefix="/api/v1/adwiser/admin", tags=["Administration"])
admin_required = require_permission("admin.manage")
ROLES = {"operator": "Operator", "engineer": "Engineer", "superadmin": "Super Admin"}
LABELS = {
    "scheduler.view": ("View scheduler", "Access scheduler and queue details"),
    "details.engineering": ("Engineering details", "See agent, queue, ACK, and event diagnostics"),
    "mac.full": ("Full MAC addresses", "View unmasked client MAC addresses"),
    "resolution.1s": ("One second resolution", "Use one second telemetry buckets"),
    "alerts.acknowledge": ("Acknowledge alerts", "Acknowledge open alerts"),
    "alerts.resolve": ("Resolve alerts", "Resolve alerts"),
    "notes.add": ("Add notes", "Add alert and event notes"),
    "export.csv": ("Export CSV", "Export view data"),
    "admin.manage": ("Manage accounts", "Manage users and role permissions"),
}


def fail(status, code, message):
    raise AuthError(status, code, message)


async def read_body(request):
    if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
        fail(415, "INVALID_REQUEST", "Content-Type must be application/json.")
    raw = bytearray()
    async for chunk in request.stream():
        if len(raw) + len(chunk) > 16384:
            fail(413, "INVALID_REQUEST", "Request body exceeds 16 KB.")
        raw.extend(chunk)
    try:
        body = json.loads(raw or b"{}")
    except (ValueError, UnicodeError):
        fail(400, "INVALID_REQUEST", "Request body must be valid JSON.")
    if not isinstance(body, dict):
        fail(400, "INVALID_REQUEST", "Request body must be a JSON object.")
    return body


def public_user(row):
    return {"userId": row["user_id"], "name": row["name"], "email": row["email"],
            "role": row["role"], "active": row["active"],
            "createdAt": epoch_ms(row["created_at"]), "lastLoginAt": epoch_ms(row["last_login_at"])}


async def users_data(db):
    rows = await db.fetch("SELECT user_id,name,email,role,active,created_at,last_login_at FROM app_user ORDER BY created_at,user_id")
    return {"users": [public_user(row) for row in rows],
            "roles": [{"role": role, "label": label} for role, label in ROLES.items()]}


async def roles_data(db):
    rows = await db.fetch("SELECT role,permission FROM role_permission ORDER BY role,permission")
    return {"permissions": [{"key": key, "label": LABELS[key][0], "description": LABELS[key][1],
                             "locked": key == "admin.manage"} for key in PERMISSIONS],
            "roles": [{"role": role, "label": label, "editable": role != "superadmin",
                       "granted": list(PERMISSIONS) if role == "superadmin" else
                       [r["permission"] for r in rows
                        if r["role"] == role
                        and r["permission"] in PERMISSIONS
                        and r["permission"] != "admin.manage"]}
                      for role,label in ROLES.items()]}


async def get_scope(db, request):
    sites = await db.fetch("SELECT site_id,name,timezone,sla_target_pct FROM site ORDER BY name,site_id")
    requested = request.query_params.get("site")
    if not sites:
        fail(503, "INTERNAL_ERROR", "No sites are configured.")
    chosen = next((s for s in sites if s["site_id"] == requested), None) if requested else sites[0]
    if chosen is None:
        fail(400, "INVALID_REQUEST", "Unknown site.")
    return sites, chosen


def time_window(request):
    params = request.query_params
    now = time.time_ns() // 1_000_000
    range_name = params.get("range", "live")
    spans = {"live": 300_000, "15m": 900_000, "1h": 3_600_000,
             "6h": 21_600_000, "24h": 86_400_000, "7d": 604_800_000}
    if range_name == "custom":
        try:
            start, end = int(params["from"]), int(params["to"])
        except (KeyError, ValueError):
            fail(400, "INVALID_REQUEST", "Custom range requires from/to epoch milliseconds.")
        if end <= start or end > now or end - start > 400 * 86_400_000:
            fail(400, "INVALID_REQUEST", "Invalid custom range.")
        if start >= end:
            fail(400, "INVALID_REQUEST", "Custom range must end after it starts.")
    elif range_name in spans and "from" not in params and "to" not in params:
        start, end = now - spans[range_name], now
    else:
        fail(400, "INVALID_REQUEST", "Invalid range.")
    span = end - start
    minimum = 1 if span <= 900_000 else 10 if span <= 21_600_000 else 60 if span <= 604_800_000 else 3600
    steps = [1,2,5,10,15,30,60,120,300,600,900,1800,3600,7200,18000,36000,72000,180000,360000]
    bucket = next((s for s in steps if s >= minimum and span <= s * 600_000), steps[-1])
    # Administration reads PostgreSQL, not historical telemetry; don't claim a rollup was read.
    return {"range": range_name, "from": start, "to": end, "bucketS": bucket, "tier": "raw"}


async def view(db, request, actor, data, scope, window):
    sites, chosen = scope
    def site_view(row):
        return {"siteId": row["site_id"], "name": row["name"], "timezone": row["timezone"],
                "slaTargetPct": row["sla_target_pct"]}
    counts = {"critical": 0, "warning": 0, "info": 0}
    for row in await db.fetch("SELECT severity,count(*) AS count FROM alert WHERE site_id=$1 AND ended_at IS NULL AND status<>'resolved' GROUP BY severity", chosen["site_id"]):
        counts[row["severity"]] = row["count"]
    session = await session_response(db, actor)
    return JSONResponse(headers={"Cache-Control": "no-store"}, content={"meta": {
        "user": session["user"], "permissions": session["permissions"],
        "sites": [site_view(s) for s in sites], "site": site_view(chosen),
        "window": window, "generatedAt": time.time_ns() // 1_000_000,
        "source": "api", "openAlerts": counts,
        "refreshS": 1 if window["range"] == "live" else 86400}, "data": data})


def validate_user(body, partial=False):
    required = {"name", "email", "role", "password"}
    allowed = required | ({"active"} if partial else set())
    if not body or not set(body) <= allowed or (not partial and set(body) != required):
        fail(400, "INVALID_REQUEST", "Provide valid account fields.")
    body = dict(body)
    if "name" in body:
        if not isinstance(body["name"], str) or not 1 <= len(body["name"].strip()) <= 100:
            fail(400, "INVALID_REQUEST", "Name must contain 1 to 100 characters.")
        body["name"] = body["name"].strip()
    if "email" in body:
        if not isinstance(body["email"], str) or len(body["email"]) > 254 or not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", body["email"].strip()):
            fail(400, "INVALID_REQUEST", "A valid email address is required.")
        body["email"] = body["email"].strip().lower()
    if "role" in body and (not isinstance(body["role"], str) or body["role"] not in ROLES):
        fail(400, "INVALID_REQUEST", "Invalid role.")
    if "active" in body and type(body["active"]) is not bool:
        fail(400, "INVALID_REQUEST", "active must be boolean.")
    if "password" in body and (not isinstance(body["password"], str) or not 10 <= len(body["password"]) <= 200):
        fail(400, "INVALID_REQUEST", "Password must contain 10 to 200 characters.")
    return body


async def password_digest(password):
    return await bounded_password_work(hash_password, password)


async def lock_admin(conn, request, actor):
    await conn.execute("SELECT pg_advisory_xact_lock($1::bigint)", 7347001)
    # Recheck authority after serializing changes, including session revocation.
    current = await conn.fetchrow("""SELECT u.user_id FROM app_user u JOIN user_session s ON s.user_id=u.user_id
        WHERE u.user_id=$1 AND u.role='superadmin' AND u.active AND s.token_hash=$2
          AND s.expires_at>now() AND s.session_version=u.session_version FOR UPDATE OF u""",
        actor["user_id"], hash_token(request.cookies.get(COOKIE_NAME, "")))
    if current is None:
        fail(403, "FORBIDDEN", "Administrator authority is no longer valid.")


async def audit(conn, scope, actor, kind, entity_id, message, details):
    await conn.execute("""INSERT INTO event(event_id,site_id,type,severity,entity_type,entity_id,message,actor,details)
        VALUES($1,$2,$3,'info','user',$4,$5,$6,$7::jsonb)""",
        "ev-" + str(uuid.uuid4()), scope[1]["site_id"], kind, entity_id, message, actor["user_id"], json.dumps(details))


@admin_router.get("/users")
async def list_users(request: Request, actor=Depends(admin_required)):
    db = request.app.state.pg_pool
    scope, window = await get_scope(db, request), time_window(request)
    return await view(db, request, actor, await users_data(db), scope, window)


@admin_router.post("/users")
async def create_user(request: Request, actor=Depends(admin_required)):
    db = request.app.state.pg_pool
    body = validate_user(await read_body(request))
    digest = await password_digest(body["password"])
    scope, window = await get_scope(db, request), time_window(request)
    uid = "u-" + str(uuid.uuid4())
    try:
        async with db.acquire() as conn, conn.transaction():
            await lock_admin(conn, request, actor)
            await conn.execute("INSERT INTO app_user(user_id,name,email,role,password_hash) VALUES($1,$2,$3,$4,$5)",
                               uid, body["name"], body["email"], body["role"], digest)
            await audit(conn, scope, actor, "user_changed", uid, "Created account " + body["email"], {"change": "created"})
    except asyncpg.UniqueViolationError:
        fail(409, "CONFLICT", "An account with that email already exists.")
    return await view(db, request, actor, await users_data(db), scope, window)


async def change_user(request, actor, user_id, body, deleting=False):
    db = request.app.state.pg_pool
    scope, window = await get_scope(db, request), time_window(request)
    digest = await password_digest(body["password"]) if "password" in body else None
    try:
        async with db.acquire() as conn, conn.transaction():
            await lock_admin(conn, request, actor)
            target = await conn.fetchrow("SELECT * FROM app_user WHERE user_id=$1 FOR UPDATE", user_id)
            if target is None:
                fail(404, "NOT_FOUND", "User was not found.")
            role = body.get("role", target["role"])
            active = body.get("active", target["active"])
            if user_id == actor["user_id"] and (role != target["role"] or not active):
                fail(409, "CONFLICT", "You cannot change your own role or disable yourself.")
            if target["role"] == "superadmin" and target["active"] and (role != "superadmin" or not active):
                count = await conn.fetchval("SELECT count(*) FROM app_user WHERE role='superadmin' AND active")
                if count <= 1:
                    fail(409, "CONFLICT", "At least one active Super Admin must remain.")
            revoke = digest is not None or not active or role != target["role"]
            await conn.execute("""UPDATE app_user SET name=$2,email=$3,role=$4,active=$5,
                password_hash=COALESCE($6,password_hash),session_version=session_version+$7 WHERE user_id=$1""",
                user_id,body.get("name",target["name"]),body.get("email",target["email"]),role,active,digest,int(revoke))
            if revoke:
                await conn.execute("DELETE FROM user_session WHERE user_id=$1", user_id)
            await audit(conn,scope,actor,"user_changed",user_id,
                        ("Disabled account " if deleting else "Updated account ") + target["email"],
                        {"change":"deleted"} if deleting else {"changed":list(body)})
    except asyncpg.UniqueViolationError:
        fail(409, "CONFLICT", "An account with that email already exists.")
    return await view(db,request,actor,await users_data(db),scope,window)


@admin_router.post("/users/{user_id}")
async def update_user(user_id: str, request: Request, actor=Depends(admin_required)):
    return await change_user(request,actor,user_id,validate_user(await read_body(request),partial=True))


@admin_router.post("/users/{user_id}/delete")
async def disable_user(user_id: str, request: Request, actor=Depends(admin_required)):
    if await read_body(request):
        fail(400,"INVALID_REQUEST","This action requires an empty JSON object.")
    return await change_user(request,actor,user_id,{"active":False},deleting=True)


@admin_router.get("/roles")
async def list_roles(request: Request, actor=Depends(admin_required)):
    db = request.app.state.pg_pool
    scope, window = await get_scope(db,request), time_window(request)
    return await view(db,request,actor,await roles_data(db),scope,window)


@admin_router.post("/roles/{role}")
async def update_role(role: str, request: Request, actor=Depends(admin_required)):
    if role == "superadmin":
        fail(409,"CONFLICT","Super Admin permissions cannot be edited.")
    if role not in ROLES:
        fail(404,"NOT_FOUND","Role was not found.")
    body = await read_body(request)
    if set(body) != {"permissions"} or not isinstance(body["permissions"],list) or any(
        not isinstance(p,str) or p not in PERMISSIONS or p == "admin.manage" for p in body["permissions"]):
        fail(400,"INVALID_REQUEST","Provide valid, non-locked permission keys.")
    next_grants = sorted(set(body["permissions"]))
    db = request.app.state.pg_pool
    scope,window = await get_scope(db,request),time_window(request)
    async with db.acquire() as conn, conn.transaction():
        await lock_admin(conn,request,actor)
        old = {r["permission"] for r in await conn.fetch("SELECT permission FROM role_permission WHERE role=$1",role)}
        new = set(next_grants)
        added, removed = sorted(new-old), sorted(old-new)

        if removed:
            await conn.execute("""
                DELETE FROM role_permission
                WHERE role=$1 AND permission=ANY($2::text[])
            """, role, removed)

        if added:
            await conn.executemany("""
                INSERT INTO role_permission(role,permission)
                VALUES($1,$2)
            """, [(role,p) for p in added])

        if added or removed:
            await audit(
                conn, scope, actor, "role_access_changed", role,
                "Updated " + role + " permissions",
                {"added": added, "removed": removed}
            )
    return await view(db,request,actor,await roles_data(db),scope,window)

@admin_router.patch("/physical-aps/{base_mac}/location")
async def update_physical_ap_location(
    base_mac: str,
    request: Request,
    actor=Depends(admin_required)
):
    """Update static floor-map coordinates."""

    base_mac = base_mac.lower()

    # Validate base MAC.
    if not re.fullmatch(
        r"(?:[0-9a-f]{2}:){5}[0-9a-f]{2}", base_mac
    ):
        fail(400, "INVALID_REQUEST", "Invalid base MAC.")

    body = await read_body(request)

    # Only location attributes are accepted.
    if set(body) != {"floor_id", "x_m", "y_m"}:
        fail(
            400,
            "INVALID_REQUEST",
            "Provide floor_id, x_m and y_m."
        )

    floor = body["floor_id"]
    x = body["x_m"]
    y = body["y_m"]

    # Reject invalid and negative coordinates.
    if (
        not isinstance(floor, str)
        or not floor.strip()
        or any(
            type(v) not in (int, float)
            or not math.isfinite(v)
            or v < 0
            for v in (x, y)
        )
    ):
        fail(
            400,
            "INVALID_REQUEST",
            "Invalid floor or coordinates."
        )

    db = request.app.state.pg_pool

    scope = await get_scope(db, request)

    site = scope[1]["site_id"]

    async with db.acquire() as conn, conn.transaction():

        # Recheck administrator authority.
        await lock_admin(conn, request, actor)

        # Retrieve floor dimensions.
        dimensions = await conn.fetchrow("""
            SELECT width_m, height_m
            FROM floor
            WHERE site_id = $1
                AND floor_id = $2
        """, site, floor)

        if dimensions is None:
            fail(
                404,
                "NOT_FOUND",
                "Floor was not found in this site."
            )

        if (
            dimensions["width_m"] is None
            or dimensions["height_m"] is None
        ):
            fail(
                400,
                "INVALID_REQUEST",
                "Configure floor dimensions first."
            )

        # Coordinates must be inside the floor.
        if (
            x > dimensions["width_m"]
            or y > dimensions["height_m"]
        ):
            fail(
                400,
                "INVALID_REQUEST",
                "Coordinates exceed floor boundaries."
            )

        # Update only location attributes.
        row = await conn.fetchrow("""
            UPDATE physical_ap
            SET
                floor_id = $3,
                x_m = $4,
                y_m = $5
            WHERE site_id = $1
                AND base_mac = $2::text::macaddr
            RETURNING
                base_mac::text AS base_mac,
                floor_id,
                x_m,
                y_m
        """, site, base_mac, floor, float(x), float(y))

        if row is None:
            fail(
                404,
                "NOT_FOUND",
                "Access point was not found in this site."
            )

        # Record location update in audit history.
        await conn.execute("""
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
                $1, $2,
                'ap_location_changed',
                'info',
                'ap',
                $3, $4, $5, $6::jsonb
            )
        """,
            "ev-" + str(uuid.uuid4()),
            site,
            base_mac,
            "Updated physical AP location",
            actor["user_id"],
            json.dumps(body)
        )

    return JSONResponse(
        {"data": dict(row)},
        headers={"Cache-Control": "no-store"}
    )


# === utils/create_admin.py ===
import asyncio
import uuid

from getpass import getpass

from app.db import create_pool


async def create_admin(name, email, password):

    password_hash = await asyncio.to_thread(
        hash_password,
        password
    )

    pool = await create_pool()

    try:
        async with pool.acquire() as conn:

            async with conn.transaction():

                await conn.execute("""
                    LOCK TABLE app_user
                    IN SHARE ROW EXCLUSIVE MODE
                """)

                exists = await conn.fetchval("""
                    SELECT EXISTS (
                        SELECT 1
                        FROM app_user
                        WHERE role = 'superadmin'
                    )
                """)

                if exists:
                    print("Super Admin already exists.")
                    return

                await conn.execute("""
                    INSERT INTO app_user (
                        user_id,
                        name,
                        email,
                        role,
                        password_hash
                    )
                    VALUES (
                        $1, $2, $3,
                        'superadmin', $4
                    )
                """,
                    str(uuid.uuid4()),
                    name,
                    email,
                    password_hash
                )

        print("Super Admin created successfully.")

    finally:
        await pool.close()


def admin_cli():

    name = input("Admin name: ").strip()
    email = input("Admin email: ").strip().lower()

    password = getpass("Password: ")
    confirm = getpass("Confirm password: ")

    if not name or len(name) > 100:
        raise ValueError("Invalid name")

    if "@" not in email or len(email) > 254:
        raise ValueError("Invalid email")

    if not 12 <= len(password) <= 128:
        raise ValueError(
            "Password must contain 12 to 128 characters"
        )

    if password != confirm:
        raise ValueError("Passwords do not match")

    asyncio.run(
        create_admin(name, email, password)
    )


if __name__ == "__main__":
    admin_cli()



@admin_router.get("/locations")
async def list_locations(request: Request, actor=Depends(admin_required)):
    db = request.app.state.pg_pool
    _, selected = await get_scope(db, request)
    site = selected["site_id"]

    floors = await db.fetch("""
        SELECT floor_id, name, width_m, height_m
        FROM floor
        WHERE site_id=$1
        ORDER BY floor_id
    """, site)

    aps = await db.fetch("""
        SELECT
            p.base_mac::text AS base_mac,
            p.floor_id,
            p.x_m,
            p.y_m,
            ARRAY(
                SELECT a.bssid::text
                FROM ap a
                WHERE a.base_mac = p.base_mac
                  AND a.site_id = p.site_id
                  AND a.retired_at IS NULL
                ORDER BY a.bssid
            ) AS bssids
        FROM physical_ap p
        WHERE p.site_id=$1
        ORDER BY p.base_mac
    """, site)

    return {"data": {
        "site": dict(selected),
        "floors": [dict(r) for r in floors],
        "aps": [dict(r) for r in aps]
    }}


@admin_router.post("/locations")
async def save_location(request: Request, actor=Depends(admin_required)):
    db = request.app.state.pg_pool
    _, selected = await get_scope(db, request)
    site = selected["site_id"]

    body = await read_body(request)
    kind = body.get("kind")

    def identifier(key):
        value = body.get(key)
        if not isinstance(value, str) or not re.fullmatch(
            r"[A-Za-z0-9_-]{1,64}", value
        ):
            fail(400, "INVALID_REQUEST", f"Invalid {key}")
        return value

    def name():
        value = body.get("name")
        if not isinstance(value, str) or not 1 <= len(value.strip()) <= 200:
            fail(400, "INVALID_REQUEST", "Invalid name")
        return value.strip()

    def dimension(key):
        value = body.get(key)
        if type(value) not in (int, float) or not 0.1 <= value <= 1000:
            fail(400, "INVALID_REQUEST", f"Invalid {key}")
        return float(value)

    async with db.acquire() as conn, conn.transaction():
        await lock_admin(conn, request, actor)

        if kind == "site":
            await conn.execute("""
                INSERT INTO site(site_id, name)
                VALUES ($1,$2)
                ON CONFLICT(site_id)
                DO UPDATE SET name=EXCLUDED.name
            """, identifier("site_id"), name())

        elif kind == "floor":
            floor = identifier("floor_id")
            width = dimension("width_m")
            height = dimension("height_m")

            outside = await conn.fetchval("""
                SELECT EXISTS(
                    SELECT 1 FROM physical_ap
                    WHERE site_id=$1 AND floor_id=$2
                    AND (x_m>$3 OR y_m>$4)
                    UNION ALL
                    SELECT 1 FROM ap
                    WHERE site_id=$1 AND floor_id=$2
                    AND (x_m>$3 OR y_m>$4)
                )
            """, site, floor, width, height)

            if outside:
                fail(409, "CONFLICT", "Existing APs exceed new dimensions.")

            saved = await conn.fetchval("""
                INSERT INTO floor(
                    floor_id, site_id, name, width_m, height_m
                )
                VALUES ($1,$2,$3,$4,$5)
                ON CONFLICT(floor_id) DO UPDATE SET
                    name=EXCLUDED.name,
                    width_m=EXCLUDED.width_m,
                    height_m=EXCLUDED.height_m
                WHERE floor.site_id=EXCLUDED.site_id
                RETURNING floor_id
            """, floor, site, name(), width, height)

            if saved is None:
                fail(409, "CONFLICT", "Floor ID belongs to another site.")

        elif kind == "delete_floor":
            floor = identifier("floor_id")

            assigned = await conn.fetchval("""
                SELECT EXISTS(
                    SELECT 1 FROM physical_ap
                    WHERE site_id=$1 AND floor_id=$2
                    UNION ALL
                    SELECT 1 FROM ap
                    WHERE site_id=$1 AND floor_id=$2
                )
            """, site, floor)

            if assigned:
                fail(409, "CONFLICT", "Remove AP assignments first.")

            await conn.execute("""
                DELETE FROM floor
                WHERE site_id=$1 AND floor_id=$2
            """, site, floor)

        elif kind == "clear_ap":
            base_mac = body.get("base_mac")

            if not isinstance(base_mac, str) or not re.fullmatch(
                r"(?:[0-9a-fA-F]{2}:){5}[0-9a-fA-F]{2}", base_mac
            ):
                fail(400, "INVALID_REQUEST", "Invalid base MAC.")

            saved = await conn.fetchval("""
                UPDATE physical_ap
                SET floor_id=NULL, x_m=NULL, y_m=NULL
                WHERE site_id=$1
                    AND base_mac=$2::text::macaddr
                RETURNING base_mac::text
            """, site, base_mac)

            if saved is None:
                fail(404, "NOT_FOUND", "Access point not found.")

            await conn.execute("""
                INSERT INTO event(
                    event_id, site_id, type, severity,
                    entity_type, entity_id, message, actor
                )
                VALUES(
                    $1,$2,'ap_location_changed','info',
                    'ap',$3,'Cleared AP location',$4
                )
            """, "ev-" + str(uuid.uuid4()), site, saved, actor["user_id"])

        else:
            fail(400, "INVALID_REQUEST", "Unsupported location operation.")

    return {"data": {"success": True}}