"""
Pseudonymization helpers.

The local database keeps real client data. Everything that leaves the database as a
report (statistics CSVs, plots, logs) must identify clients only by an alias code such
as CLIENT_00042. The mapping lives in the private table `client_alias` in the local DB,
so a code can always be traced back to the real client from pgAdmin:

    SELECT full_name FROM client_alias WHERE client_code = 'CLIENT_00042';

Codes are assigned in random order (not alphabetical) so they reveal nothing about the name.
"""
from datetime import date
from pathlib import Path

import pandas as pd
from sqlalchemy import text

ALIAS_TABLE = 'client_alias'

_CREATE_SQL = f"""
CREATE TABLE IF NOT EXISTS {ALIAS_TABLE} (
    alias_id    SERIAL PRIMARY KEY,
    full_name   TEXT NOT NULL UNIQUE,
    client_code TEXT GENERATED ALWAYS AS ('CLIENT_' || LPAD(alias_id::text, 5, '0')) STORED,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""

# Every name seen in any table gets a code (invoices/estimates can reference names
# that are missing from clients).
_FILL_SQL = f"""
INSERT INTO {ALIAS_TABLE} (full_name)
SELECT s.full_name
FROM (
    SELECT full_name FROM clients
    UNION SELECT full_name FROM estimates
    UNION SELECT full_name FROM invoices
) s
WHERE s.full_name IS NOT NULL
  AND s.full_name <> ''
  AND NOT EXISTS (SELECT 1 FROM {ALIAS_TABLE} a WHERE a.full_name = s.full_name)
ORDER BY RANDOM();
"""


def ensure_client_aliases(engine, logger=None):
    """Create the alias table if needed and assign codes to any new client names."""
    with engine.begin() as conn:
        conn.execute(text(_CREATE_SQL))
        added = conn.execute(text(_FILL_SQL)).rowcount
    if logger:
        logger.info(f"Client aliases up to date ({added} new codes assigned)")
    return added


def write_review_file(df, base_dir, name, logger=None):
    """
    Save row-level details that need a human look (orphans, name mismatches, dropped rows)
    to data/review/ -- a private folder -- instead of writing client data into the logs.
    Returns the path written, or None if df is empty.
    """
    if df is None or len(df) == 0:
        return None
    review_dir = Path(base_dir) / 'data' / 'review'
    review_dir.mkdir(parents=True, exist_ok=True)
    path = review_dir / f"{name}_{date.today():%Y-%m-%d}.csv"
    df.to_csv(path, index=False)
    if logger:
        logger.warning(f"{len(df)} rows need review -> {path}")
    return path


def names_to_frame(names, column='full_name'):
    return pd.DataFrame(sorted(names), columns=[column])
