"""
Sync the Joist CSV exports into the Docker PostgreSQL database. Used for the first full load
AND for the weekly refresh (refresh.bat): safe to run as often as you like.

Sources
    clients   : the newest full export  data/clients/<year>/Clients-<m>.csv  (or --clients-file)
    estimates : every monthly file      data/estimates/**/YYYY-M.csv  (also YYYY-M-1.csv)
    invoices  : every monthly file      data/invoices/**/YYYY-M.csv
    Separator (comma/TAB) is detected per file; tax column spellings
    (Tax / tax / TAX / Sales tax) are merged into one `tax` column.

Steps
    1. read + clean + deduplicate everything in pandas
    2. upsert into the DB -- one transaction, all or nothing:
         new documents/clients are inserted, changed ones are updated, the rest untouched
    3. clients.join_date = first estimate date_created (where still empty)
    4. mark revised estimates: estimates.superseded_by (see MARK_REVISIONS)
    5. assign anonymous client codes (client_alias)
    Rows that need a human look go to data/review/ (private); the console/log shows counts only.

Usage (from scripts/):
    python load_history.py --dry-run     # read + validate only, no DB needed
    python load_history.py               # load into the DB
"""
import argparse
import configparser
import logging
import re
from datetime import date
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from anonymize import ensure_client_aliases, write_review_file
from ingest_data import clean_df_cols, db_url_from_config

BASE_DIR = Path(__file__).resolve().parent.parent
MONTHLY_FILE = re.compile(r'^(\d{4})-(\d{1,2})(?:-\d+)?\.csv$')

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s',
                    handlers=[logging.StreamHandler(),
                              logging.FileHandler(BASE_DIR / 'logs' / 'load_history.log', mode='a')]
                    if (BASE_DIR / 'logs').exists() else [logging.StreamHandler()])
log = logging.getLogger('load_history')

COLUMN_MAP = {
    'estimate #': 'estimate_number', 'invoice #': 'invoice_number', 'client name': 'full_name',
    'subtotal': 'subtotal', 'total': 'total', 'date issued': 'date_issued', 'date created': 'date_created',
    'payment received less refunds': 'payment_received_less_refunds',
}
TAX_NAMES = {'tax', 'sales tax'}
CLIENT_MAP = {
    'Name': 'full_name', 'Email Address': 'email_address', 'Phone (mobile)': 'phone_mobile',
    'Phone (other)': 'phone_other', 'Address': 'address', 'Address 2': 'address_2', 'City': 'city',
    'State / Province': 'state_province', 'Zip / Postal Code': 'zip_postal_code',
    'Private Notes': 'private_notes', '**(Do not change this) Joist Client ID': 'joist_client_id',
}
CLIENT_TEXT_COLS = ['full_name', 'address', 'address_2', 'city', 'state_province', 'private_notes']
CLIENT_DB_COLS = list(CLIENT_MAP.values())


# ---------------------------------------------------------------- reading
def read_monthly(entity):
    """Read every monthly file of an entity into one normalized DataFrame."""
    files = sorted((f for f in (BASE_DIR / 'data' / entity).rglob('*.csv') if MONTHLY_FILE.match(f.name)),
                   key=lambda f: tuple(int(x) for x in MONTHLY_FILE.match(f.name).groups()))
    frames = []
    for f in files:
        with open(f, encoding='utf-8-sig', errors='replace') as fh:
            sep = '\t' if '\t' in fh.readline() else ','
        df = pd.read_csv(f, sep=sep, dtype=str, encoding='utf-8-sig')
        df.columns = [c.strip() for c in df.columns]

        # merge every tax spelling into one column (first non-empty value wins)
        tax_cols = [c for c in df.columns if c.lower() in TAX_NAMES]
        tax = df[tax_cols].bfill(axis=1).iloc[:, 0] if tax_cols else None
        df = df.drop(columns=tax_cols).rename(columns=lambda c: COLUMN_MAP.get(c.lower(), c))
        df['tax'] = tax
        df['_file'] = f.name
        frames.append(df)
    log.info(f"{entity}: read {len(files)} monthly files, {sum(len(x) for x in frames)} rows")
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def money(s):
    return pd.to_numeric(s.astype(str).str.replace(r'[\$,\s]', '', regex=True), errors='coerce')


def prepare_documents(df, number_col, today):
    """Clean, type and deduplicate estimates or invoices."""
    review = []
    df = clean_df_cols(df, ['full_name'])
    df[number_col] = pd.to_numeric(df[number_col], errors='coerce').astype('Int64')
    for col in ['subtotal', 'tax', 'total', 'payment_received_less_refunds']:
        if col in df.columns:
            df[col] = money(df[col])
    df['date_issued'] = pd.to_datetime(df['date_issued'], errors='coerce').dt.date
    df['date_created'] = pd.to_datetime(df['date_created'], errors='coerce', utc=True)

    bad = (df['full_name'] == '') | df[number_col].isna() | df['date_issued'].isna()
    if bad.any():
        log.warning(f"{number_col}: {int(bad.sum())} rows without name, number or issue date (see review)")
        review.append(df[bad])
    df = df[~bad]

    # the same document can appear in several monthly files -> keep the latest version
    before = len(df)
    # stable sort: on equal dates the row from the later file (newer export) wins
    df = df.sort_values(['date_created', 'date_issued'], kind='stable').drop_duplicates(subset=[number_col], keep='last')
    log.info(f"{number_col}: {before - len(df)} duplicate rows removed, {len(df)} unique documents")

    df['ingested_date'] = today
    df['source'] = 'joist'
    return df.drop(columns=['_file']), (pd.concat(review) if review else None)


CLIENT_FILE = re.compile(r'^Clients(-\d{1,2})?\.csv$')  # Clients.csv or Clients-11.csv (case-sensitive)


def is_joist_clients_export(path):
    with open(path, encoding='utf-8-sig', errors='replace') as fh:
        return '**(Do not change this) Joist Client ID' in fh.readline()


def latest_clients_file():
    """Newest Joist clients export in data/clients/ or data/clients/<year>/ (by modification time)."""
    clients_dir = BASE_DIR / 'data' / 'clients'
    candidates = [f for f in [*clients_dir.glob('*.csv'), *clients_dir.glob('*/*.csv')]
                  if CLIENT_FILE.match(f.name) and is_joist_clients_export(f)]
    if not candidates:
        raise FileNotFoundError('No Joist clients export (Clients.csv / Clients-<m>.csv) in data/clients/')
    return max(candidates, key=lambda f: f.stat().st_mtime)


def prepare_clients(path, today):
    df = pd.read_csv(path, dtype=str, encoding='utf-8-sig')
    df.columns = [c.strip() for c in df.columns]
    df = df.rename(columns=CLIENT_MAP)[CLIENT_DB_COLS].copy()
    df = clean_df_cols(df, CLIENT_TEXT_COLS)
    # emails: only trim spaces -- the generic cleaner would turn john_doe@x into 'john doe@x'
    df['email_address'] = df['email_address'].str.strip()
    df['joist_client_id'] = pd.to_numeric(df['joist_client_id'], errors='coerce').astype('Int64')
    df = df.replace({'': None})
    df = df[df['full_name'].notna()]

    before = len(df)
    df = df.sort_values('joist_client_id', ascending=False, na_position='last') \
           .drop_duplicates(subset=['full_name'], keep='first')
    log.info(f"clients: {path.name}: {before} rows -> {len(df)} unique names "
             f"({before - len(df)} duplicates resolved by highest Joist Client ID)")
    df['ingested_date'] = today
    df['source'] = 'joist'
    return df


# ---------------------------------------------------------------- writing
DOC_FIELDS = {
    'estimates': ['full_name', 'subtotal', 'tax', 'total', 'date_issued', 'date_created'],
    'invoices': ['full_name', 'subtotal', 'tax', 'total', 'date_issued', 'date_created',
                 'payment_received_less_refunds'],
}


def upsert_documents(conn, df, table, key):
    """
    Insert new estimates/invoices and update the ones that changed in Joist (total, date,
    payment...), matched by document number. Weekly re-exports of the same month are safe.
    """
    fields = DOC_FIELDS[table]
    cols = [key, *fields, 'ingested_date', 'source']
    df = df[[c for c in cols if c in df.columns]]
    cols = list(df.columns)
    conn.execute(text(f"CREATE UNIQUE INDEX IF NOT EXISTS ux_{table}_{key} ON {table} ({key})"))
    conn.execute(text(f"CREATE TEMP TABLE stage_{table} ON COMMIT DROP AS "
                      f"SELECT {', '.join(cols)} FROM {table} WITH NO DATA"))
    df.to_sql(f'stage_{table}', conn, if_exists='append', index=False, method='multi', chunksize=1000)
    upd = [f for f in fields if f in cols]
    result = conn.execute(text(f"""
        INSERT INTO {table} AS t ({', '.join(cols)})
        SELECT {', '.join(cols)} FROM stage_{table}
        ON CONFLICT ({key}) DO UPDATE
           SET {', '.join(f'{f} = EXCLUDED.{f}' for f in upd)}
         WHERE {' OR '.join(f't.{f} IS DISTINCT FROM EXCLUDED.{f}' for f in upd)}
        RETURNING (xmax = 0) AS inserted
    """)).fetchall()
    inserted = sum(1 for r in result if r.inserted)
    log.info(f"{table}: inserted {inserted} new, updated {len(result) - inserted} changed, "
             f"{len(df) - len(result)} unchanged")


def upsert_clients(conn, df):
    """
    The newest clients export is the source of truth: insert new names and refresh the
    contact fields of existing ones. join_date / ingested_date of existing clients are kept.
    """
    conn.execute(text("CREATE TEMP TABLE stage_clients (LIKE clients INCLUDING DEFAULTS) ON COMMIT DROP"))
    df.to_sql('stage_clients', conn, if_exists='append', index=False, method='multi', chunksize=1000)
    fields = [c for c in CLIENT_DB_COLS if c != 'full_name']
    changed = ' OR '.join(f"c.{f} IS DISTINCT FROM EXCLUDED.{f}" for f in fields)
    result = conn.execute(text(f"""
        INSERT INTO clients AS c ({', '.join(CLIENT_DB_COLS)}, ingested_date, source)
        SELECT {', '.join(CLIENT_DB_COLS)}, ingested_date, source FROM stage_clients
        ON CONFLICT (full_name) DO UPDATE
           SET {', '.join(f'{f} = EXCLUDED.{f}' for f in fields)}
         WHERE {changed}
        RETURNING (xmax = 0) AS inserted
    """)).fetchall()
    inserted = sum(1 for r in result if r.inserted)
    log.info(f"clients: inserted {inserted} new, updated {len(result) - inserted} with newer details, "
             f"{len(df) - len(result)} unchanged")


SET_JOIN_DATE = text("""
UPDATE clients c
SET join_date = s.first_estimate
FROM (SELECT full_name, MIN(date_created)::date AS first_estimate FROM estimates GROUP BY full_name) s
WHERE c.full_name = s.full_name AND c.join_date IS NULL;
""")


# Joist saves a revised estimate under a NEW number. Estimates of one client form one project
# while each next estimate is created <= :days after the previous one (chain); an invoice for
# the client in between starts a new project. The latest version (date_created) is current,
# older versions get superseded_by = its number. Recomputed in full every run (idempotent).
# Rows are flagged, not deleted: the monthly CSVs would bring deleted rows back. See issue #1.
MARK_REVISIONS = text("""
WITH o AS (
    SELECT estimate_number, full_name, date_created,
           lag(date_created) OVER w AS prev_created
    FROM estimates
    WHERE date_created IS NOT NULL
    WINDOW w AS (PARTITION BY full_name ORDER BY date_created, estimate_number)
), b AS (
    SELECT o.*,
           CASE WHEN prev_created IS NULL
                  OR date_created - prev_created > make_interval(days => :days)
                  OR EXISTS (SELECT 1 FROM invoices i
                             WHERE i.full_name = o.full_name
                               AND i.date_created > o.prev_created AND i.date_created <= o.date_created)
                THEN 1 ELSE 0 END AS new_project
    FROM o
), p AS (
    SELECT b.*, SUM(new_project) OVER (PARTITION BY full_name ORDER BY date_created, estimate_number) AS project
    FROM b
), l AS (
    SELECT estimate_number,
           NULLIF(FIRST_VALUE(estimate_number) OVER (PARTITION BY full_name, project
                  ORDER BY date_created DESC, estimate_number DESC), estimate_number) AS newer
    FROM p
)
UPDATE estimates e SET superseded_by = l.newer
FROM l
WHERE e.estimate_number = l.estimate_number AND e.superseded_by IS DISTINCT FROM l.newer
""")

# After-the-fact check: invoices (2022+, when invoicing in Joist is complete) whose amount
# matches an earlier estimate of the same client (+/-1%). The latest such estimate should be
# a current version; a falling share means the revision window is too wide.
INVOICE_CHECK = text("""
WITH m AS (
    SELECT (SELECT e.superseded_by IS NULL FROM estimates e
            WHERE e.full_name = i.full_name AND e.date_created <= i.date_created
              AND abs(e.total - i.total) <= greatest(1, 0.01 * i.total)
            ORDER BY e.date_created DESC LIMIT 1) AS current_version
    FROM invoices i
    WHERE i.date_issued >= DATE '2022-01-01' AND i.total > 0
)
SELECT count(current_version) AS matched, count(*) FILTER (WHERE current_version) AS ok FROM m
""")


def mark_revisions(conn, days):
    conn.execute(text("ALTER TABLE estimates ADD COLUMN IF NOT EXISTS superseded_by BIGINT"))
    changed = conn.execute(MARK_REVISIONS, {'days': days}).rowcount
    total, superseded = conn.execute(text(
        "SELECT count(*), count(superseded_by) FROM estimates")).one()
    log.info(f"estimates: {superseded} of {total} are older versions of a revised estimate "
             f"(window {days} days; {changed} flags changed) -> {total - superseded} current")
    matched, ok = conn.execute(INVOICE_CHECK).one()
    if matched:
        log.info(f"invoice check: {ok} of {matched} invoices (2022+) that match an estimate "
                 f"match a current version ({ok / matched:.0%})")


def main():
    p = argparse.ArgumentParser(description='Load the full Joist history into PostgreSQL')
    p.add_argument('--config', default='config.ini')
    p.add_argument('--clients-file', type=Path, help='Full clients export (default: newest Clients-*.csv)')
    p.add_argument('--dry-run', action='store_true', help='Read and validate only; do not touch the DB')
    p.add_argument('--revision-days', type=int, default=3,
                   help='A new estimate for the same client within this many days is a revision (default 3)')
    args = p.parse_args()
    today = date.today()

    clients = prepare_clients(args.clients_file or latest_clients_file(), today)
    estimates, est_review = prepare_documents(read_monthly('estimates'), 'estimate_number', today)
    invoices, inv_review = prepare_documents(read_monthly('invoices'), 'invoice_number', today)

    write_review_file(est_review, BASE_DIR, 'history_estimates_rejected', log)
    write_review_file(inv_review, BASE_DIR, 'history_invoices_rejected', log)

    # documents whose client is not in the clients export
    known = set(clients['full_name'])
    orphans = pd.concat([
        estimates.loc[~estimates['full_name'].isin(known), ['full_name']].assign(kind='estimate'),
        invoices.loc[~invoices['full_name'].isin(known), ['full_name']].assign(kind='invoice'),
    ]).groupby(['full_name', 'kind']).size().unstack(fill_value=0).reset_index()
    log.info(f"orphans: {len(orphans)} client names used in estimates/invoices but missing from the clients export")
    write_review_file(orphans, BASE_DIR, 'history_orphan_names', log)

    # cross-check against the dump of the previous (local) database, numbers only
    prev = BASE_DIR / 'data' / 'estimates' / '2025' / 'estimates_previous_db.csv'
    if prev.exists():
        prev_numbers = set(pd.to_numeric(pd.read_csv(prev, usecols=['estimate_number'])['estimate_number'],
                                         errors='coerce').dropna().astype(int))
        missing = prev_numbers - set(estimates['estimate_number'].dropna().astype(int))
        log.info(f"cross-check: previous DB had {len(prev_numbers)} estimates; "
                 f"{len(missing)} of them are not in the monthly files")

    if args.dry_run:
        log.info("Dry run: nothing written to the database")
        return

    config = configparser.ConfigParser()
    if not config.read(args.config):
        raise FileNotFoundError(f"Config file not found at {args.config}")
    engine = create_engine(db_url_from_config(config))
    try:
        with engine.begin() as conn:  # all or nothing
            upsert_clients(conn, clients)
            upsert_documents(conn, estimates, 'estimates', 'estimate_number')
            upsert_documents(conn, invoices, 'invoices', 'invoice_number')
            updated = conn.execute(SET_JOIN_DATE).rowcount
            log.info(f"clients: join_date set for {updated} clients")
            mark_revisions(conn, args.revision_days)
        ensure_client_aliases(engine, log)
    finally:
        engine.dispose()
    log.info("History load finished")


if __name__ == '__main__':
    main()
