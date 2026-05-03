-- Schema for the "primary" target database used by stress-test templates.
-- Loaded by the postgres image's docker-entrypoint-initdb.d hook on first
-- start; subsequent restarts reuse the volume and skip this file.

CREATE TABLE IF NOT EXISTS users (
    id   integer PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE IF NOT EXISTS log (
    id  bigserial PRIMARY KEY,
    ts  timestamptz NOT NULL DEFAULT now(),
    msg text NOT NULL
);

CREATE INDEX IF NOT EXISTS log_ts_idx ON log (ts DESC);

INSERT INTO users (id, name) VALUES
    (1,  'Ada Lovelace'),
    (7,  'Grace Hopper'),
    (42, 'Alan Turing'),
    (99, 'Margaret Hamilton')
ON CONFLICT (id) DO NOTHING;
