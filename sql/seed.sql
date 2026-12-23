INSERT INTO events (id, opens_at)
VALUES ('concert-2026', now() - interval '1 minute')
ON CONFLICT (id) DO NOTHING;

INSERT INTO tickets (event_id, state)
SELECT 'concert-2026', 'AVAILABLE'
FROM generate_series(1, 10000)
WHERE (SELECT count(*) FROM tickets WHERE event_id = 'concert-2026') = 0;
