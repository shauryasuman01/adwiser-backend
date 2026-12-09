BEGIN;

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


-- Extend the existing event table.

ALTER TABLE event
DROP CONSTRAINT event_type_check;

ALTER TABLE event
ADD CONSTRAINT event_type_check CHECK (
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
);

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


-- Preserve the current identity as an observation,
-- without claiming it was valid before last_seen.

INSERT INTO client_identity_history (
    site_id, mac, valid_from,
    ip, device_type, mac_randomised
)
SELECT
    site_id, mac, last_seen,
    ip, device_type, mac_randomised
FROM client
WHERE last_seen IS NOT NULL;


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
