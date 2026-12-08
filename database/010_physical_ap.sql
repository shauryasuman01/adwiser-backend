BEGIN;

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

ALTER TABLE ap
ADD COLUMN base_mac MACADDR;

ALTER TABLE ap
ADD CONSTRAINT ap_physical_device_fk
FOREIGN KEY (site_id, base_mac)
REFERENCES physical_ap(site_id, base_mac);

CREATE INDEX idx_ap_base_mac
ON ap(base_mac);

CREATE INDEX idx_physical_ap_site
ON physical_ap(site_id);

COMMIT;
