-- Placeholder schema for the eventual PostgreSQL queue backend
-- (see docs/QUEUE.md). The current implementation in internal/inmem
-- does NOT use this database; it's provisioned here so the stress-test
-- harness is ready when the PG backend lands.
--
-- The queue's own EnsureSchema() will create the real tables idempotently.
-- This file just gives the database a non-empty initial state and a
-- sentinel row that operators can grep for to confirm provisioning.

CREATE TABLE IF NOT EXISTS adb_meta (
    key   text PRIMARY KEY,
    value text NOT NULL,
    set_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO adb_meta (key, value) VALUES
    ('initialized_by', 'testdata/init-queue.sql'),
    ('purpose',        'reserved for switcher PG queue backend')
ON CONFLICT (key) DO NOTHING;
