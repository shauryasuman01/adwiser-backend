BEGIN;

INSERT INTO site (
    site_id, name, timezone
)
VALUES (
    'site-01', 'Pilot Site', 'Asia/Kolkata'
)
ON CONFLICT DO NOTHING;

INSERT INTO floor (
    floor_id, site_id, name,
    width_m, height_m, rooms
)
VALUES (
    'floor-01', 'site-01', 'Pilot Floor',
    60, 40, '[]'::jsonb
)
ON CONFLICT DO NOTHING;

COMMIT;