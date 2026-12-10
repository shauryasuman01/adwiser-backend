BEGIN;

-- ADWISER final PostgreSQL schema (baseline 1).
-- Fresh databases only. Existing installations must use the installer.
-- Raw telemetry and schedule snapshots remain in InfluxDB.

-- 1. Site
CREATE TABLE IF NOT EXISTS site (
    site_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'Asia/Kolkata',
    sla_target_pct DOUBLE PRECISION DEFAULT 99.0
        CHECK (sla_target_pct BETWEEN 0 AND 100)
);


-- 2. Floor
CREATE TABLE IF NOT EXISTS floor (
    floor_id TEXT PRIMARY KEY,
    site_id TEXT NOT NULL REFERENCES site(site_id),
    name TEXT NOT NULL,
    plan_image_url TEXT,
    width_m DOUBLE PRECISION,
    height_m DOUBLE PRECISION,
    rooms JSONB NOT NULL DEFAULT '[]'::jsonb,

    UNIQUE (site_id, floor_id)
);


CREATE TABLE physical_ap (
    base_mac MACADDR PRIMARY KEY,

    site_id TEXT NOT NULL
        REFERENCES site(site_id),

    floor_id TEXT,

    x_m DOUBLE PRECISION,
    y_m DOUBLE PRECISION,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (site_id, base_mac),

    FOREIGN KEY (site_id, floor_id)
        REFERENCES floor(site_id, floor_id),

    CHECK (
        (
            floor_id IS NULL
            AND x_m IS NULL
            AND y_m IS NULL
        )
        OR
        (
            floor_id IS NOT NULL
            AND x_m IS NOT NULL
            AND y_m IS NOT NULL
            AND x_m >= 0
            AND y_m >= 0
        )
    )
);

CREATE TABLE IF NOT EXISTS ap (
    bssid MACADDR PRIMARY KEY,
    site_id TEXT NOT NULL REFERENCES site(site_id),

    ssid TEXT NOT NULL,
    band TEXT NOT NULL CHECK (
        band IN ('2.4 GHz', '5 GHz', '6 GHz')
    ),
    channel INTEGER NOT NULL CHECK (channel > 0),
    channel_width_mhz INTEGER NOT NULL CHECK (channel_width_mhz > 0),
    configured_tx_power_dbm DOUBLE PRECISION NOT NULL,

    vendor TEXT,
    model TEXT,
    mgmt_ip INET,
    fw_version TEXT,
    agent_version TEXT,

    floor_id TEXT,
    x_m DOUBLE PRECISION,
    y_m DOUBLE PRECISION,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    retired_at TIMESTAMPTZ,
    base_mac MACADDR,

    CONSTRAINT ap_physical_device_fk
        FOREIGN KEY (site_id, base_mac)
        REFERENCES physical_ap(site_id, base_mac),

    FOREIGN KEY (site_id, floor_id)
        REFERENCES floor(site_id, floor_id),

    CHECK (
        (floor_id IS NULL AND x_m IS NULL AND y_m IS NULL)
        OR
        (floor_id IS NOT NULL AND x_m IS NOT NULL
         AND y_m IS NOT NULL AND x_m >= 0 AND y_m >= 0)
    )
);

CREATE TABLE IF NOT EXISTS client (
    site_id TEXT NOT NULL REFERENCES site(site_id),
    mac MACADDR NOT NULL,

    mac_randomised BOOLEAN DEFAULT FALSE,
    hostname TEXT,
    label TEXT,

    device_type TEXT DEFAULT 'unknown' CHECK (
        device_type IN (
            'robot',
            'camera',
            'laptop',
            'phone',
            'unknown'
        )
    ),

    owner TEXT,
    ip INET,
    first_seen TIMESTAMPTZ DEFAULT NOW(),
    last_seen TIMESTAMPTZ DEFAULT NOW(),

    PRIMARY KEY (site_id, mac)
);

-- 6. SLA Class
CREATE TABLE IF NOT EXISTS sla_class (
    sla_class_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    lat_percentile INTEGER DEFAULT 95,
    lat_bound_ms DOUBLE PRECISION,
    min_thpt_mbps DOUBLE PRECISION,
    max_loss_pct DOUBLE PRECISION,
    max_jitter_ms DOUBLE PRECISION,
    eval_window_s INTEGER DEFAULT 1
        CHECK (eval_window_s > 0)
);


-- 7. Network Flow
CREATE TABLE IF NOT EXISTS flow (
    flow_id TEXT NOT NULL,    
    site_id TEXT NOT NULL REFERENCES site(site_id),
    name TEXT NOT NULL,
    mac MACADDR NOT NULL,
    sla_class_id TEXT REFERENCES sla_class(sla_class_id),

    direction TEXT NOT NULL CHECK (
        direction IN ('uplink', 'downlink')
    ),

    src_ip INET,
    src_port INTEGER CHECK (
        src_port BETWEEN 0 AND 65535
    ),
    dst_ip INET,
    dst_port INTEGER CHECK (
        dst_port BETWEEN 0 AND 65535
    ),
    proto TEXT,
    dscp INTEGER CHECK (dscp BETWEEN 0 AND 63),
    classifier TEXT,
    managed BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    created_by TEXT,
    retired_at TIMESTAMPTZ,

    PRIMARY KEY (site_id, flow_id),

    FOREIGN KEY (site_id, mac)
        REFERENCES client(site_id, mac));


-- Indexes for faster lookups

CREATE INDEX IF NOT EXISTS idx_ap_site
    ON ap(site_id);

CREATE INDEX IF NOT EXISTS idx_floor_site
    ON floor(site_id);

CREATE INDEX IF NOT EXISTS idx_flow_site
    ON flow(site_id);

CREATE INDEX IF NOT EXISTS idx_flow_station
    ON flow(site_id, mac);

CREATE INDEX idx_ap_base_mac
ON ap(base_mac);

CREATE INDEX idx_physical_ap_site
ON physical_ap(site_id);

-- User accounts

CREATE TABLE IF NOT EXISTS app_user (
    user_id TEXT PRIMARY KEY,

    name TEXT NOT NULL CHECK (
        LENGTH(name) BETWEEN 1 AND 100
    ),

    email TEXT NOT NULL,

    role TEXT NOT NULL CHECK (
        role IN (
            'operator',
            'engineer',
            'superadmin'
        )
    ),

    password_hash TEXT NOT NULL,

    session_version INTEGER NOT NULL DEFAULT 1,

    active BOOLEAN NOT NULL DEFAULT TRUE,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    last_login_at TIMESTAMPTZ
);


CREATE UNIQUE INDEX IF NOT EXISTS app_user_email_lower_uq
    ON app_user (LOWER(email));


-- Role permissions

CREATE TABLE IF NOT EXISTS role_permission (

    role TEXT NOT NULL CHECK (
        role IN ('operator', 'engineer')
    ),

    permission TEXT NOT NULL,

    PRIMARY KEY (role, permission),

    CHECK (permission <> 'admin.manage')
);

CREATE TABLE IF NOT EXISTS user_session (
    token_hash TEXT PRIMARY KEY,

    user_id TEXT NOT NULL
        REFERENCES app_user(user_id)
        ON DELETE CASCADE,

    session_version INTEGER NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_session_user
    ON user_session(user_id);

CREATE INDEX IF NOT EXISTS idx_session_expiry
    ON user_session(expires_at);

CREATE TABLE IF NOT EXISTS alert_rule (
  rule_id text PRIMARY KEY, name text NOT NULL,
  entity_type text NOT NULL CHECK (entity_type IN ('site','ap','client','flow','controller','user')),
  metric text NOT NULL, operator text NOT NULL CHECK (operator IN ('>','<','=','>=','<=')),
  threshold numeric, threshold_ref text, duration_s integer NOT NULL CHECK (duration_s >= 0),
  severity text NOT NULL CHECK (severity IN ('critical','warning','info')), enabled boolean NOT NULL DEFAULT true
);
CREATE TABLE IF NOT EXISTS alert (
  alert_id text PRIMARY KEY, site_id text NOT NULL REFERENCES site(site_id), rule_id text REFERENCES alert_rule(rule_id),
  source text NOT NULL CHECK (source IN ('rule','anomaly')), detector text, title text NOT NULL,
  severity text NOT NULL CHECK (severity IN ('critical','warning','info')),
  entity_type text NOT NULL CHECK (entity_type IN ('site','ap','client','flow','controller','user')),
  entity_id text NOT NULL, score numeric(4,3) CHECK (score BETWEEN 0 AND 1),
  started_at timestamptz NOT NULL, ended_at timestamptz,
  status text NOT NULL DEFAULT 'open' CHECK (status IN ('open','acknowledged','resolved')),
  acked_by text REFERENCES app_user(user_id), acked_at timestamptz,
  resolved_by text REFERENCES app_user(user_id), resolved_at timestamptz,
  context jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE TABLE IF NOT EXISTS event (
  event_id text PRIMARY KEY, site_id text REFERENCES site(site_id), ts timestamptz NOT NULL DEFAULT now(),
  type text NOT NULL CHECK (
      type IN (
          'association',
          'association_observed',
          'association_unknown',
          'disassociation',
          'roam',
          'channel_change',
          'agent_connected',
          'agent_disconnected',
          'schedule_recomputed',
          'alert_raised',
          'alert_cleared',
          'alert_acknowledged',
          'alert_resolved',
          'note_added',
          'user_signed_in',
          'user_changed',
          'role_access_changed',
          'ap_location_changed'
      )
  ),
  severity text NOT NULL DEFAULT 'info' CHECK (severity IN ('critical','warning','info')),
  entity_type text CHECK (entity_type IN ('site','ap','client','flow','controller','user')),
  entity_id text, message text NOT NULL, actor text NOT NULL DEFAULT 'system', details jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS event_site_ts_idx ON event(site_id, ts DESC);
CREATE INDEX IF NOT EXISTS event_entity_ts_idx ON event(entity_type, entity_id, ts DESC);
CREATE INDEX IF NOT EXISTS alert_site_status_started_idx ON alert(site_id, status, started_at DESC);

CREATE TABLE IF NOT EXISTS alert_note (
  note_id text PRIMARY KEY,
  alert_id text NOT NULL REFERENCES alert(alert_id) ON DELETE CASCADE,
  user_id text NOT NULL REFERENCES app_user(user_id),
  ts timestamptz NOT NULL DEFAULT now(),
  text text NOT NULL CHECK (length(text) BETWEEN 1 AND 2000)
);
CREATE TABLE IF NOT EXISTS event_note (
  note_id text PRIMARY KEY,
  event_id text NOT NULL REFERENCES event(event_id) ON DELETE CASCADE,
  user_id text NOT NULL REFERENCES app_user(user_id),
  ts timestamptz NOT NULL DEFAULT now(),
  text text NOT NULL CHECK (length(text) BETWEEN 1 AND 2000)
);
CREATE INDEX IF NOT EXISTS alert_note_alert_idx ON alert_note(alert_id);
CREATE INDEX IF NOT EXISTS event_note_event_idx ON event_note(event_id);


CREATE UNIQUE INDEX IF NOT EXISTS alert_active_condition_idx
 ON alert(site_id,rule_id,entity_type,entity_id)
 WHERE rule_id IS NOT NULL AND ended_at IS NULL AND status <> 'resolved';

CREATE TABLE IF NOT EXISTS login_failure (
  failure_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  email text NOT NULL,
  address text NOT NULL,
  ts timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS login_failure_email_ts_idx ON login_failure(email,ts DESC);
CREATE INDEX IF NOT EXISTS login_failure_address_ts_idx ON login_failure(address,ts DESC);
CREATE INDEX IF NOT EXISTS login_failure_ts_idx ON login_failure(ts);

CREATE TABLE client_association_state (
    site_id TEXT NOT NULL,
    mac MACADDR NOT NULL,

    status TEXT NOT NULL CHECK (
        status IN ('Connected', 'Disconnected', 'Unknown')
    ),

    bssid MACADDR,
    base_mac MACADDR,

    observed_since TIMESTAMPTZ,
    last_confirmed_at TIMESTAMPTZ,
    checked_at TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (site_id, mac),

    FOREIGN KEY (site_id, mac)
        REFERENCES client(site_id, mac),

    CHECK (
        (status = 'Connected'
            AND bssid IS NOT NULL
            AND observed_since IS NOT NULL)
        OR
        (status <> 'Connected'
            AND bssid IS NULL
            AND base_mac IS NULL
            AND observed_since IS NULL)
    )
);

CREATE INDEX client_assoc_site_status_idx
ON client_association_state(site_id, status);


CREATE INDEX client_event_history_idx
ON event(site_id, entity_id, ts)
WHERE entity_type = 'client';


-- Historical identity attributes.

CREATE TABLE client_identity_history (
    site_id TEXT NOT NULL,
    mac MACADDR NOT NULL,

    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,

    ip INET,
    device_type TEXT,
    mac_randomised BOOLEAN,

    PRIMARY KEY (site_id, mac, valid_from),

    FOREIGN KEY (site_id, mac)
        REFERENCES client(site_id, mac),

    CHECK (
        valid_to IS NULL
        OR valid_to > valid_from
    )
);

CREATE UNIQUE INDEX client_identity_current_idx
ON client_identity_history(site_id, mac)
WHERE valid_to IS NULL;


CREATE FUNCTION record_client_identity_history()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    previous client_identity_history%ROWTYPE;
BEGIN

    IF NEW.last_seen IS NULL THEN
        RETURN NEW;
    END IF;

    SELECT *
    INTO previous
    FROM client_identity_history
    WHERE site_id = NEW.site_id
      AND mac = NEW.mac
      AND valid_to IS NULL
    FOR UPDATE;

    IF FOUND THEN

        IF NEW.last_seen < previous.valid_from THEN
            RETURN NEW;
        END IF;

        IF (
            previous.ip,
            previous.device_type,
            previous.mac_randomised
        ) IS NOT DISTINCT FROM (
            NEW.ip,
            NEW.device_type,
            NEW.mac_randomised
        ) THEN
            RETURN NEW;
        END IF;

        IF NEW.last_seen = previous.valid_from THEN

            UPDATE client_identity_history
            SET ip = NEW.ip,
                device_type = NEW.device_type,
                mac_randomised = NEW.mac_randomised
            WHERE site_id = NEW.site_id
              AND mac = NEW.mac
              AND valid_from = previous.valid_from;

            RETURN NEW;

        END IF;

        UPDATE client_identity_history
        SET valid_to = NEW.last_seen
        WHERE site_id = NEW.site_id
          AND mac = NEW.mac
          AND valid_to IS NULL;

    END IF;

    INSERT INTO client_identity_history (
        site_id, mac, valid_from,
        ip, device_type, mac_randomised
    )
    VALUES (
        NEW.site_id,
        NEW.mac,
        NEW.last_seen,
        NEW.ip,
        NEW.device_type,
        NEW.mac_randomised
    );

    RETURN NEW;

END;
$$;

CREATE TRIGGER client_identity_history_trigger
AFTER INSERT OR UPDATE OF
    ip, device_type, mac_randomised, last_seen
ON client
FOR EACH ROW
EXECUTE FUNCTION record_client_identity_history();

COMMIT;