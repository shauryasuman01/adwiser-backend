BEGIN;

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

COMMIT;
