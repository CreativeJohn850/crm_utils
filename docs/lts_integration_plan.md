# Plan: integrate creative_floors into LTS (bld3ws-leads)

Status: **plan only, nothing implemented.** Written 2026-12-03.
Projects: `creative_floors` (this repo) and LTS (`C:\Users\Manager\Documents\Claude\rgf3ws\bld3ws-leads`).

---

## 1. Where we are

| | creative_floors | LTS |
|---|---|---|
| Purpose | Business growth: revenue, win rate, seasonality, customers, all Joist history | Lead tracking: leads → projects → customers, staff workflow |
| Stack | Python scripts, Streamlit + Plotly, PostgreSQL 17.6 (Docker) | FastAPI + SQLAlchemy + Alembic, React + Recharts, PostgreSQL 17.7 primary + replica |
| Runs on | This PC only, bound to 127.0.0.1 | Internet-facing server (nginx + Let's Encrypt) |
| Joist data | **All** clients, estimates (2018 →), invoices, payments; weekly automatic | Only estimates + clients uploaded **by hand** on the Joist Leads page, filtered to a time window, to create leads |
| Getting Joist data | Playwright scraper (`joist_export.py`), weekly via Task Scheduler | Manual CSV upload (`POST /joist-leads/scan`) |
| Client key | `full_name` (Joist estimates/invoices carry only the name) | `joist_id` (Joist Client ID) in `leads_joist`; leads matched on email/phone |
| Privacy model | Local-only. Reports show `CLIENT_xxxxx` codes, real names never leave the PC | Staff see real names; role-based access (admin routes exist) |

### Overlap and gaps

- **Two parsers for the same Joist CSVs.** LTS `services/joist_sync.py` handles the BOM, money and
  dates. creative_floors `load_history.py` also handles TAB separators, the four tax-column
  spellings, `-1` files and upserts. They should become one.
- **Invoices and payments only exist in creative_floors.** LTS cannot tell which estimates were
  won or what was paid.
- **LTS projects have unused links.** `projects.estimate` and `projects.invoice` are integer
  columns, which look like Joist document numbers, but nothing fills them from Joist. A sync could
  update a project's status and cost automatically.
- **LTS Reports show lead activity only** (funnel, sources, weekly chart). Revenue and growth
  live only in the Streamlit dashboard.

---

## 2. Target

LTS becomes the single home: **one database, one UI, one Joist sync**.

```
Joist ──(scraper, weekly)──> Joist CSVs ──(upload, API token)──> LTS backend
                                                                 ├─ joist_* tables (upsert, full history)
                                                                 ├─ Joist Leads: scans from synced data (no manual upload)
                                                                 ├─ projects: estimate/invoice → status + cost
                                                                 └─ /stats/growth/* → React "Growth" page (admin only)
```

creative_floors is retired at the end, or kept as a local read-only fallback (decision D6).

---

## 3. Decisions needed before starting

| # | Decision | Options | Recommendation |
|---|---|---|---|
| D1 | **Client PII and revenue on an internet-facing server.** Today it stays on this PC by design | (a) move all of it to LTS; (b) move only aggregates; (c) keep it local and integrate only through the Joist Leads feed | (a), **but only after Phase 0**. LTS already holds names, emails and phones for leads, so the new risk is mostly revenue and the full client history |
| D2 | Where the Joist scraper runs | (a) stays on this PC and uploads files to LTS; (b) a container on the server | (a) first. The Joist password and the permanent export token stay off the server. Revisit after a few months |
| D3 | Who sees Growth reports | all users / admin only | **Admin only** (revenue, top customers) |
| D4 | Real names in Growth reports | codes like today / real names linking to the customer record | Real names, admin only. Codes are mainly useful for sharing screenshots; keep a "hide names" toggle |
| D5 | Projects updated from Joist (status → `won` when an invoice exists, cost from the estimate total) | automatic / suggest-only / none | Suggest-only first: show the difference and let a user confirm. Like Joist Leads decision 16, it would rewrite history otherwise |
| D6 | creative_floors after the move | delete / keep as local fallback | Keep it for 2–3 months of side-by-side comparison, then retire it |
| D7 | Documents deleted in Joist | ignore (as today) / mark missing / delete | Mark `missing_in_joist` when a re-exported month no longer contains a number. Never delete |

---

## 4. Phases (each independently deployable)

Same approach as `docs/joist_sync.md` in LTS: small, isolated phases, with the risky write last.

### Phase 0: LTS security hardening (blocker for moving revenue and history)

These come from LTS `README.md` → Known issues. They must be fixed before more customer data goes to the server:

- [ ] Remove `backups/lts_db_backup_2026-02-12.sql` from git **and its history**, since it holds customer data
- [ ] Rotate the logins hard-coded in `mockups/capture-screenshots.*` and `docs/WEB_FORMS_COLLECTION.json`, and move them to env vars
- [ ] Move the DB and replication passwords out of `docker-compose.yml`, `init-primary.sh` and `postgresql_db_setup.sql` into `.env`
- [ ] Stop publishing 5432, 5433 and 8000 on the host (or bind them to 127.0.0.1); nginx is the only public entry
- [ ] Add a `.dockerignore`, because `COPY . .` currently ships `.env`, `venv` and `lts.db` into the image
- [ ] Decide on and fix the access rule for activity logs, and the 3 failing backend tests
- [ ] Back up the server database encrypted, off the server (`scripts/backup.sh` → verify a restore)

**Done when:** no secrets or customer data in git, only nginx reachable from outside, and a restore has been tested.

### Phase 1: Data layer (inert)

Alembic migration in LTS house style: UUID primary keys, `String` + named `CheckConstraint`,
`DateTime(timezone=True)`, separate `op.create_index()` calls.

| Table | Key columns |
|---|---|
| `joist_clients` | `joist_client_id` UNIQUE, `full_name`, `name_key` (trimmed + lower-case), email, phones, address, city, zip, notes, `first_seen_at`, `last_seen_at` |
| `joist_estimates` | `estimate_number` UNIQUE, `client_name`, `name_key`, `subtotal`/`tax`/`total` **Numeric(12,2)**, `date_issued`, `date_created`, `missing_in_joist` |
| `joist_invoices` | `invoice_number` UNIQUE, same as estimates + `payment_received` Numeric(12,2) |
| `joist_sync_runs` | `started_at`, `finished_at`, `status`, `source` (`upload`/`backfill`), files, inserted/updated/unchanged counts per table, `created_by` |

- Use money as `Numeric`, not `Float` (`projects.project_cost` is Float, a known rounding risk; leave it alone).
- Keep these tables apart from `leads`/`customers`. They are a mirror of Joist, not CRM records.
- No router is registered and the API is unchanged. Verify with `alembic upgrade head` and `downgrade -1` on a scratch PostgreSQL.

### Phase 2: Sync service (port `load_history.py`)

- `backend/app/services/joist_history_sync.py`:
  - reads one or more monthly files plus `Clients.csv`;
  - detects TAB vs comma and merges the tax columns;
  - dedupes by document number and upserts (insert new, update changed, leave unchanged);
  - records a `joist_sync_runs` row.
- **One shared parser.** Move `read_joist_csv`, `parse_money` and `parse_dates` from `joist_sync.py`
  into `services/joist_csv.py`, add TAB support and the tax variants, and make both features use it.
- **Upsert that works in tests.** LTS tests run on SQLite and its notes say to avoid PostgreSQL-only
  `on_conflict_*`. Either choose the dialect's `insert().on_conflict_do_update` (both PostgreSQL and
  SQLite support it in SQLAlchemy), or do it in chunks: select existing numbers, then insert or update.
- Endpoint `POST /api/v1/joist-history/upload` (multipart, 1–n files):
  - admin role, or a dedicated service account with an API token;
  - returns the counts;
  - add it to `api_root()` in the same commit (`test_api_root.py`).
- Tests use fixture CSVs (synthetic, no real data): BOM header, TAB file, `Sales tax` header,
  `$1,234.56`, `-1` file, and the three weekly-upload cases already verified here (week 1 inserts;
  week 2 inserts 1, updates 1, leaves 1 unchanged; week 3 changes nothing).

### Phase 3: Backfill and weekly feed

- **Backfill:** a one-off script reads the creative_floors database and loads it through the Phase 2
  service, so the same code path is used. Source `backfill`.
- **Check:** row counts and per-month totals in LTS must equal creative_floors, compared with an
  aggregate SQL query on both sides.
- **Weekly feed:** `weekly_job.bat` gets a step after `joist_export.py`. A new
  `scripts/upload_to_lts.py` posts the downloaded files to the endpoint, using a token from a
  git-ignored `lts.ini`.
- **Side by side:** keep loading the local database as well for 2–3 months and compare the weekly
  counts (D6).

### Phase 4: Growth reports in LTS (port of the Streamlit dashboard)

- Backend `GET /api/v1/stats/growth/...` endpoints return **aggregates only**. Port the SQL from
  `creative_floors/dashboard/app.py`.
- Frontend page **Growth** (admin route), built with Recharts and the LTS design system:
  - Filter row: period, group by Month/Quarter/Year, city, job size.
  - KPI tiles compared with the same months last year.
  - Charts:
    - revenue per period
    - year-over-year growth (like-for-like months)
    - rolling 12 months
    - seasonality
    - estimates vs invoices
    - win rate by cohort
    - new vs returning customers
    - top 10 customers
    - revenue by city
    - job-size mix
    - open pipeline
    - invoiced vs paid
  - Keep the rules that made the Streamlit version readable:
    - one axis per chart;
    - fixed colours per year or series;
    - a data table behind each chart;
    - the pre-2022 data caveats.
- Reuse LTS's `calculate_project_size()` so "job size" means the same thing on both pages.

### Phase 5: Connect to leads and projects (the only phase that changes CRM records)

1. **Joist Leads without manual upload.** The scan can run over `joist_estimates` + `joist_clients`
   from the database instead of uploaded CSVs. `scan_joist_files` is refactored to take DataFrames,
   and the upload path stays as a fallback. The rest of the scan → import → promote flow is unchanged.
2. **Projects.** Match `projects.estimate`/`invoice` to `joist_estimates`/`joist_invoices`, then:
   - show the Joist total and status on the project page;
   - per D5, offer "Joist says: invoiced → mark won? / cost 4,250 → update?".
3. **Customers.** Link `customers` to `joist_client_id`, for lifetime revenue on the customer page.
4. **Orphans.** Show Joist names with no matching client, today's `data/review` file, as an admin
   list in LTS.

### Phase 6: Retire creative_floors (after D6 period)

- Disable the "CreativeFloors Weekly Refresh" task, or reduce it to export + upload.
- `docker compose down` here. Keep one encrypted dump of the local database, then remove the volume.
- Move `joist_export.py` + `joist_selectors.ini` into LTS `scripts/` (or keep them here if D2 stays (a)).
- Archive this repo with a note pointing to LTS.

---

## 5. Risks

| Risk | Mitigation |
|---|---|
| Revenue and full client history exposed on an internet-facing server | Phase 0 first; admin-only routes; aggregates-only stats endpoints; encrypted off-server backups |
| Retroactive changes to LTS reports (backdated dates, merged leads) | D5 suggest-only; Phase 5 last; announce it to users |
| Name-based matching (Joist estimates have no client ID) | Use `joist_client_id` wherever Joist provides it; email/phone for leads (already LTS's rule); never merge on name alone |
| Joist changes its website and the scraper breaks | Already handled: all-or-nothing, the log says which step failed, selectors are in an ini file |
| Two systems drift during side-by-side | Weekly reconciliation of counts and monthly totals; one sync code path after Phase 3 |
| LTS test suite already has failures (backend 3, frontend 33) | Fix or quarantine them in Phase 0 so new tests mean something |

---

## 6. Open questions

1. Answers to D1–D7.
2. Where is the production compose file? LTS README notes `docker-compose.prod.yml` was never committed.
3. Which LTS roles exist besides admin, and who should see the Growth page?
4. Should invoices create **customers** in LTS automatically (a paid invoice = a customer), or stay
   reporting-only?
5. Does the LTS server have room and a backup plan for about 20k more rows plus growth? (Small, but confirm the backups.)
