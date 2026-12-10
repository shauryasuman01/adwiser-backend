BEGIN;

-- ADWISER initial configuration (baseline 1).
-- Apply only when initializing a new database.

-- Default permissions

INSERT INTO role_permission (role, permission)
VALUES
    ('operator', 'alerts.acknowledge'),
    ('operator', 'export.csv'),

    ('engineer', 'scheduler.view'),
    ('engineer', 'details.engineering'),
    ('engineer', 'mac.full'),
    ('engineer', 'resolution.1s'),
    ('engineer', 'alerts.acknowledge'),
    ('engineer', 'alerts.resolve'),
    ('engineer', 'notes.add'),
    ('engineer', 'export.csv')

ON CONFLICT DO NOTHING;

INSERT INTO alert_rule(rule_id,name,entity_type,metric,operator,threshold,duration_s,severity) VALUES
 ('r-ap-util','High channel utilisation','ap','ap_radio.util_busy_pct','>',60,60,'warning'),
 ('r-ap-retry','High AP retry rate','ap','ap_radio.tx_retry_pct','>',10,60,'warning'),
 ('r-flow-violation','Flow SLA violation','flow','flow_kpi.sla_state','=',2,30,'warning'),
 ('r-ack-lat','High ACK latency','ap','ack_fb.lat_p95_ms','>',5,30,'info'),
 ('r-client-rssi','Weak client signal','client','sta_link.rssi_dbm','<',-70,60,'info'),
 ('r-client-retry','High client retry rate','client','sta_link.tx_retry_pct','>',10,60,'info')
ON CONFLICT(rule_id) DO NOTHING;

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