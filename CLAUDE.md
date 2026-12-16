# CLAUDE.md

Guidance for Claude Code when working in this repository.

## What this project is

A small Python ETL + dashboard for a flooring business CRM. Joist (estimating/invoicing SaaS,
no API) CSV exports are downloaded by a Playwright scraper, loaded into PostgreSQL (Docker) and
shown in a Streamlit dashboard (Docker). Weekly, unattended, via Windows Task Scheduler.
`readme.md` is the user guide (where results are, troubleshooting, setup).

## Privacy rules (IMPORTANT — follow these by default)

The `data/` and `logs/` folders contain real client PII
(names, emails, phones, addresses, private notes) and revenue figures.

- **Never print row-level data** from CSVs, logs or the DB into the conversation. Inspect
  structure only: headers (`head -1`), row counts, dtypes, null counts, aggregates.
- If a sample is needed, mask it first (e.g. hash names/emails, replace with `CLIENT_0001`).
- **Never read `scripts/config.ini` or `scripts/joist.ini` values** — they hold DB / Joist
  credentials. Read keys only. Joist export URLs carry an `auth_token` query param: never
  log or print it.
- Never commit `data/`, `logs/`, `*.log`, `*.csv`, `.env`, `config.ini`, `joist.ini`,
  `scripts/.joist_session/` (enforced by `.gitignore`).
- Do not send any of this data to external services.

## Layout

```
data/
  clients/Clients.csv                    # full "all-time" client export, replaced every run
  estimates/old/<yyyy>-<m>.csv           # one file per month, 2018-04 → 2026-10 (history)
  estimates/<yyyy>/<yyyy>-<m>.csv        # newer months written by joist_export.py
  invoices/...                           # same layout (older files TAB-separated)
  estimates/2025/estimates_previous_db.csv  # dump of the pre-Docker DB, used for a cross-check
  review/                                # rows needing a human look (write_review_file)
  clients/{customers,leads,all_clients}.csv  # exports.py output
logs/            # weekly_job.log, joist_export_<date>.log, load_history.log, failure screenshots
weekly_job.bat   # scheduled job (no pauses)
refresh.bat      # manual: load data/ + restart dashboard
docker-compose.yml, db/init/01_schema.sql, dashboard/
scripts/
  requirements.txt       # pandas, SQLAlchemy, psycopg2-binary, playwright
  config.ini             # [DATABASE] DB_USER/PASSWORD/HOST/PORT/NAME, [PATHS] BASE_DIR (secret)
  joist.ini              # [JOIST] URL, EMAIL, PASSWORD (secret)
  joist_selectors.ini    # Playwright selectors for Joist pages (no secrets)
  joist_export.py        # step 1: download CSVs from Joist
  load_history.py        # step 2: upsert CSVs into the DB
  ingest_data.py         # helpers (clean_df_cols, db_url_from_config); its other functions are unused
  anonymize.py           # client alias codes + private review files
  exports.py             # segment exports: customers / leads / all_clients / email issues
```

All scripts are run **from inside `scripts/`**.

## Inputs (Joist CSV exports)

| Entity    | Columns in Joist export | Notes |
|-----------|------------------------|-------|
| Clients   | Name, Email Address, Phone (mobile), Phone (other), Address, Address 2, City, State / Province, Zip / Postal Code, Private Notes, `**(Do not change this) Joist Client ID` | Always full history; duplicates by Name |
| Estimates | Estimate #, Client Name, Subtotal, [Tax / Sales tax], Total, Date Issued, Date Created | One file per month; tax column name changed in 2024 |
| Invoices  | Invoice #, Client Name, Subtotal, [Tax], Total, Date Issued, Date Created, Payment Received Less Refunds | One file per month; TAB-separated |

## Database (PostgreSQL) — tables written

- `clients`: full_name, email_address, phone_mobile, phone_other, address, address_2, city,
  state_province, zip_postal_code, private_notes, joist_client_id, join_date, ingested_date
  ingested_time, source.
- `estimates`: estimate_number, full_name, subtotal, tax, total, date_issued, date_created, ingested_date,
  superseded_by (NULL = current version, see revised estimates below)
- `invoices`: invoice_number, full_name, subtotal, tax, total, date_issued, date_created,
  payment_received_less_refunds, ingested_date

**Join key everywhere is `full_name` (text)** — there is no client ID linkage from Joist
estimates/invoices. This is the root of most data-quality problems.

## Pipeline

`weekly_job.bat`: `joist_export.py` → `load_history.py` (→ `ensure_client_aliases`) → restart
dashboard. `exports.py` is run by hand for marketing lists.

## Anonymization model

- The **local DB keeps real data** (by design). Report outputs are pseudonymized.
- `scripts/anonymize.py` → `ensure_client_aliases(engine)` maintains the private table
  `client_alias(alias_id, full_name, client_code)`; codes look like `CLIENT_00042`, assigned
  in random order. It runs at the end of `load_history.py`.
- Report outputs (dashboard, any future report) must use `client_code`, never `full_name`.
  Re-identify locally in pgAdmin: `SELECT full_name FROM client_alias WHERE client_code = '...'`.
- Logs carry counts and estimate/invoice numbers only. Row-level details that need human
  review (case mismatches, orphans, dropped rows) go to `data/review/<name>_<date>.csv`
  via `write_review_file()`.
- `exports.py` customer/lead lists intentionally keep names+emails (marketing use, local only).

## Database (Docker)

PostgreSQL runs in Docker, not as a local install: `docker-compose.yml` (postgres:17.6,
bound to 127.0.0.1 only, data in named volume `pgdata`). Credentials live in `.env`
(git-ignored, see `.env.example`) and must match `scripts/config.ini` (DB_HOST=localhost).
`db/init/01_schema.sql` creates the tables on the first start of an empty volume only —
schema changes after that need a manual `ALTER` or `docker compose down -v` (wipes data).

```
docker compose up -d        # start
docker compose down         # stop, keep data
```

## Dashboard (Docker)

`dashboard/` = Streamlit + Plotly app, service `dashboard` in docker-compose → http://localhost:8501
(bound to 127.0.0.1). Reads the DB directly over a **read-only** session; queries never select
`full_name` — clients appear only as `client_alias.client_code`. Data cached 5 min.
Filters (one row, above the tabs, shared by both): period, group by Week (Mon-Sun)/Month/Quarter/Year,
city, job-size band. Two tabs (`st.tabs`):
- **KPIs**: 6 KPI tiles (revenue, invoices, average invoice, new customers, estimates sent, win rate,
  each vs same months last year), estimates vs invoices, win rate by first-estimate cohort, top 10
  customers (codes), open pipeline (90d).
- **Financials**: revenue per period, YoY growth (like-for-like months), rolling-12m trend,
  seasonality by year, new vs returning revenue, revenue by city, job-size mix, invoiced vs paid.
Shared computations (KPI values, `monthly`/`per` series, helpers) run before the tabs.
Colors follow the dataviz reference palette (light/dark). Rebuild after edits:
`docker compose up -d --build dashboard`.
Data caveats shown in the UI: invoicing before 2022 is incomplete in Joist; payments recorded reliably from 2022.

## Running

**Automated weekly job:** Task Scheduler task "CreativeFloors Weekly Refresh" (Sunday 23:00,
runs only while the user is logged on, catches up if missed) → `weekly_job.bat` (no pauses, log
`logs/weekly_job.log`): `scripts/joist_export.py` → start Docker Desktop if needed → `load_history.py`
→ restart dashboard. Stops at the first failing step.

`scripts/joist_export.py` (Playwright, Chromium): logs in with `joist.ini` (session kept in
`scripts/.joist_session/`, git-ignored), reads month links from the Export dialog (URL
`.../{estimates|invoices}/export/YYYY/M.csv?...auth_token=...`, permanent token, never logged),
downloads current month (+ previous in days 1-7; `--month YYYY-M`), clients via ⋮ → Export.
A current month not yet listed (the 1st) is skipped with a warning.
Stages in `data/.staging_*`, validates (Joist header, ≥90% of current rows), then replaces all
or nothing. Monthly file replaces an existing same-named file wherever it is (e.g. `old/`), else
`data/<entity>/<yyyy>/`. Selectors in `scripts/joist_selectors.ini` (no hashed CSS classes;
Joist's "Sign In" is type=button, the type=submit button is Apple sign-in). `--headed`, `--dry-run`.

**Manual refresh: `refresh.bat`** at the repo root.
User overwrites the Joist exports (`data/clients/Clients.csv`, `data/estimates/<yyyy>/<yyyy>-<m>.csv`,
`data/invoices/<yyyy>/<yyyy>-<m>.csv`), then runs it. It starts the containers
(`docker compose up -d --wait`), runs `scripts/load_history.py`, restarts the dashboard (clears cache).

`scripts/load_history.py` is the single sync path (first full load AND weekly):
- reads every `data/{estimates,invoices}/**/YYYY-M[-1].csv` (auto-detects TAB/comma, merges
  Tax/tax/TAX/Sales tax), dedupes by document number (latest date_created / later file wins)
- clients: newest `Clients.csv` / `Clients-<m>.csv` (exact name + Joist ID header check) by mtime,
  override with `--clients-file`
- one transaction; UPSERT: new rows inserted, changed rows updated (clients by full_name,
  documents by number — unique indexes `ux_estimates_estimate_number`, `ux_invoices_invoice_number`),
  unchanged rows untouched. Unchanged input → "0 inserted, 0 updated" (verified).
- `--dry-run` validates without touching the DB.
- Revised estimates (issue #1): Joist saves a revision under a NEW estimate number. After the
  upsert, `mark_revisions` recomputes `estimates.superseded_by` (number of the newer version,
  NULL = current): same client, next estimate created <= `--revision-days` (default 3) after
  the previous one, no invoice in between -> same project, latest `date_created` wins. Flagged,
  not deleted (the CSVs would re-insert deleted rows). The column is added automatically
  (`ADD COLUMN IF NOT EXISTS`). Each run logs an invoice check: share of 2022+ invoices whose
  matching estimate (same client, total +/-1%) is a current version (97% at 3 days).
  Dashboard and any estimate count must filter `superseded_by IS NULL`.
- Not handled: documents deleted in Joist stay in the DB.

Customer/lead lists: `python exports.py`. Alias table uses a generated column → PostgreSQL 12+.

## Known issues / remaining

- Name-based joins remain the core data-quality weakness (names are now cleaned before
  comparison, but genuinely different spellings still create separate clients).
- Removed 2026-12-03 (in git history if needed): `all_ingestor.py`, `ingest.py`, `transfrom.py`
  (static CSV/JPG reports, replaced by the dashboard), `finding_semo.py`, `export_estimates_csv.py`.
