-- Schema for the "reporting" target database used by stress-test templates.

CREATE TABLE IF NOT EXISTS events (
    id  bigserial PRIMARY KEY,
    ts  timestamptz NOT NULL DEFAULT now(),
    kind text NOT NULL,
    payload jsonb
);

CREATE INDEX IF NOT EXISTS events_ts_idx   ON events (ts DESC);
CREATE INDEX IF NOT EXISTS events_kind_idx ON events (kind);

-- Seed a small backfill so SELECT count(*) returns something non-trivial.
INSERT INTO events (ts, kind, payload)
SELECT now() - (g || ' minutes')::interval,
       CASE g % 3 WHEN 0 THEN 'click' WHEN 1 THEN 'view' ELSE 'purchase' END,
       jsonb_build_object('seq', g)
FROM generate_series(1, 1000) g;
