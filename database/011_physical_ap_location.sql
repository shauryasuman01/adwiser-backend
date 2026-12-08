BEGIN;

-- Reject conflicting existing coordinates.
DO $$
BEGIN
    IF EXISTS (
        SELECT base_mac
        FROM (
            SELECT DISTINCT base_mac, floor_id, x_m, y_m
            FROM ap
            WHERE base_mac IS NOT NULL
              AND floor_id IS NOT NULL
        ) AS locations
        GROUP BY base_mac
        HAVING COUNT(*) > 1
    ) THEN
        RAISE EXCEPTION 'Conflicting BSSID locations';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM physical_ap p
        JOIN ap a ON a.base_mac = p.base_mac
        WHERE p.floor_id IS NOT NULL
          AND a.floor_id IS NOT NULL
          AND (p.floor_id, p.x_m, p.y_m)
              IS DISTINCT FROM
              (a.floor_id, a.x_m, a.y_m)
    ) THEN
        RAISE EXCEPTION 'Conflicting physical AP locations';
    END IF;
END $$;

-- Transfer existing coordinates.
UPDATE physical_ap p
SET
    floor_id = a.floor_id,
    x_m = a.x_m,
    y_m = a.y_m
FROM (
    SELECT DISTINCT
        base_mac, site_id, floor_id, x_m, y_m
    FROM ap
    WHERE base_mac IS NOT NULL
      AND floor_id IS NOT NULL
) a
WHERE p.base_mac = a.base_mac
  AND p.site_id = a.site_id;

-- Remove redundant per-BSSID location values.
UPDATE ap
SET floor_id = NULL,
    x_m = NULL,
    y_m = NULL
WHERE base_mac IS NOT NULL;

COMMIT;
