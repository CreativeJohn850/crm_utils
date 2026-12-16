-- Schema for the Creative Floors CRM database.
-- Executed automatically by the postgres container the first time it starts (empty volume).
-- Column names match what the Python ingesters write (scripts/ingest_data.py, scripts/ingest.py).

CREATE TABLE IF NOT EXISTS clients (
    client_id        SERIAL PRIMARY KEY,
    full_name        TEXT NOT NULL UNIQUE,      -- join key used by estimates/invoices
    email_address    TEXT,
    phone_mobile     TEXT,
    phone_other      TEXT,
    address          TEXT,
    address_2        TEXT,
    city             TEXT,
    state_province   TEXT,
    zip_postal_code  TEXT,
    private_notes    TEXT,
    joist_client_id  BIGINT,
    join_date        DATE,                      -- first estimate date
    ingested_date    DATE,
    ingested_time    TIMESTAMP,                 -- used by the old full loader (ingest.py)
    source           TEXT DEFAULT 'joist'
);

-- No foreign key to clients(full_name): Joist exports contain estimates/invoices whose
-- client is missing from the clients export ("orphans"). They are kept and reported
-- in data/review/ instead of making the whole monthly load fail.
CREATE TABLE IF NOT EXISTS estimates (
    db_est_id        SERIAL PRIMARY KEY,
    estimate_number  BIGINT,
    full_name        TEXT,
    subtotal         NUMERIC(12,2),
    tax              NUMERIC(12,2),
    total            NUMERIC(12,2),
    date_issued      DATE,
    date_created     TIMESTAMPTZ,
    ingested_date    DATE,
    ingested_time    TIMESTAMP,
    source           TEXT DEFAULT 'joist',
    superseded_by    BIGINT                     -- newer version of a revised estimate; NULL = current (load_history.py)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_estimates_estimate_number ON estimates (estimate_number);
CREATE INDEX IF NOT EXISTS ix_estimates_full_name ON estimates (full_name);
CREATE INDEX IF NOT EXISTS ix_estimates_issued    ON estimates (date_issued);

CREATE TABLE IF NOT EXISTS invoices (
    db_inv_id                      SERIAL PRIMARY KEY,
    invoice_number                 BIGINT,
    full_name                      TEXT,
    subtotal                       NUMERIC(12,2),
    tax                            NUMERIC(12,2),
    total                          NUMERIC(12,2),
    date_issued                    DATE,
    date_created                   TIMESTAMPTZ,
    payment_received_less_refunds  NUMERIC(12,2),
    ingested_date                  DATE,
    ingested_time                  TIMESTAMP,
    source                         TEXT DEFAULT 'joist'
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_invoices_invoice_number ON invoices (invoice_number);
CREATE INDEX IF NOT EXISTS ix_invoices_full_name ON invoices (full_name);
CREATE INDEX IF NOT EXISTS ix_invoices_issued    ON invoices (date_issued);

-- Private lookup: real name <-> anonymous code used in all reports (see scripts/anonymize.py)
CREATE TABLE IF NOT EXISTS client_alias (
    alias_id    SERIAL PRIMARY KEY,
    full_name   TEXT NOT NULL UNIQUE,
    client_code TEXT GENERATED ALWAYS AS ('CLIENT_' || LPAD(alias_id::text, 5, '0')) STORED,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
