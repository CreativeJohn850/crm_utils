# Creative Floors CRM data

Joist (our estimating/invoicing app) has no API. This project downloads Joist's CSV exports,
loads them into a local PostgreSQL database and shows a growth dashboard.
Everything runs on this PC; client data never leaves it.

```
Joist website ──(joist_export.py)──> data\*.csv ──(load_history.py)──> database ──> dashboard
                 every Sunday 23:00 via Task Scheduler (weekly_job.bat)
```

---

## Using it

**Nothing to do week to week.** Every **Sunday at 23:00** the task "CreativeFloors Weekly Refresh"
downloads the latest exports from Joist, updates the database and refreshes the dashboard.
The PC must be on and you logged in; if it was off, the job runs the next time you log in.

### Where to see the results

| What | Where |
|---|---|
| **Dashboard**: revenue, growth, win rate, cities, top customers, pipeline | http://localhost:8501 |
| Did the weekly job work? | `logs\weekly_job.log`; each run ends with `weekly job OK` or `weekly job FAILED` |
| Rows that need a manual look (rejected rows, client names missing from the clients export) | `data\review\` (one file per type per run) |
| Customer list (has an invoice), lead list (estimate, no invoice), all clients | `data\clients\customers.csv`, `leads.csv`, `all_clients.csv`; run `python exports.py` in `scripts\` |
| Who is `CLIENT_00042`? | Any SQL client (e.g. pgAdmin) on `localhost:5432`: `SELECT full_name FROM client_alias WHERE client_code = 'CLIENT_00042';` |

The dashboard shows clients only as codes (`CLIENT_00042`), never by name, so it can be shown to others.

### How the dashboard is started (and after a PC restart)

The dashboard is not a Windows service. It is a **Docker container** (`creative_floors_dashboard`)
run by **Docker Desktop**, next to the database container (`creative_floors_db`).

| Who / what | How | When |
|---|---|---|
| **Docker Desktop** | Both containers have `restart: unless-stopped` in `docker-compose.yml`, so Docker starts them again whenever Docker Desktop starts (database first, then the dashboard once the database is healthy) | Each time Docker Desktop starts |
| **Weekly job** (`weekly_job.bat`) | Starts Docker Desktop if needed (waits up to ~3 min), then `docker compose up -d --wait db dashboard`, loads the data, restarts the dashboard | Sunday 23:00, or at the next login if missed |
| **You, by hand** | Double-click `refresh.bat`, or run `docker compose up -d` in this folder | Any time |

**After a PC restart:**

1. Nothing runs until you **log in** (Docker Desktop is a desktop app).
2. Docker Desktop starts at login, **if** Docker Desktop → Settings → General →
   *"Start Docker Desktop when you sign in to your computer"* is ticked. Keep it ticked.
3. Docker then starts the database and the dashboard by itself (about 30–60 s). No script needed.
4. Data is kept (Docker volume `pgdata`); the dashboard shows what was last loaded.
5. Exception: if you stopped the containers yourself (`docker compose down` or *Stop* in
   Docker Desktop), they stay off after a restart until the next weekly job or `refresh.bat`.

**Dashboard not loading?** Open Docker Desktop (or run `refresh.bat`) and wait a minute.

### Run it now (instead of waiting for Sunday)

```
schtasks /run /tn "CreativeFloors Weekly Refresh"
```
Then check `logs\weekly_job.log`. Or open Task Scheduler, find the task, then Run.

**Which months does a run load?** Joist exports whole months, so every run downloads the
**full current month**, and in the first 7 days of a month also the **full previous month** again
(e.g. a run on Dec 3 loads all of November + Dec 1-3). To re-load one specific past month
(download + database + dashboard restart), run from this folder:
```
weekly_job.bat --month 2026-11
```

### When the job fails

Look at the end of `logs\weekly_job.log`. **A failed run never changes the data:** files are only
replaced when all downloads pass their checks, and the database load is all-or-nothing.

| Message in the log | What to do |
|---|---|
| `timed out at step "login"` | Joist password changed: update `scripts\joist.ini`, delete the folder `scripts\.joist_session`, then run the job again |
| `timed out at step "..."` + screenshot | Joist changed its pages. See the screenshot in `logs\` and fix the selector in `scripts\joist_selectors.ini`. Test with `python joist_export.py --headed --dry-run` |
| `looks incomplete, not replacing` | The download had fewer rows than the current file. Usually a temporary Joist problem; run the job again later |
| `Docker Desktop did not start` | Start Docker Desktop by hand, then run the job again |
| `... not listed in the Joist export dialog` | Only with `--month`: that month is not in Joist's export list (a brand-new current month is skipped automatically) |

### Manual options

All of these run from the `scripts\` folder:

| Command | What it does |
|---|---|
| `python joist_export.py --dry-run` | Download and check the Joist files but replace nothing |
| `python joist_export.py --month 2026-3` | Download one specific month (plus clients) |
| `python joist_export.py --headed` | Same, with the browser visible |
| `python load_history.py --dry-run` | Check what the database load would do, without writing |
| `python exports.py` | Write the customer / lead / all-clients lists to `data\clients\` |

`refresh.bat` (double-click) loads whatever CSVs are in `data\` and refreshes the dashboard.
Use it if you exported files from Joist by hand.

---

## How it works

**Downloads (`scripts\joist_export.py`).** It logs in to Joist (the login is remembered in
`scripts\.joist_session\`) and downloads:
- the estimates and invoices of the **current month**;
- in the first 7 days of a month, the **previous month** again, to catch late changes;
- the **full clients list**.

Each file is checked (it is a Joist export and does not have fewer rows than the current file) before
it replaces the old one in `data\`.

**Database load (`scripts\load_history.py`).** It reads all monthly files and the clients file, then:
- adds new estimates, invoices and clients;
- updates rows that changed in Joist;
- leaves the rest untouched.

Running it twice changes nothing the second time.

**Data folders:**
```
data\clients\Clients.csv                  full clients export (replaced every run)
data\estimates\old\2026-9.csv             one file per month; existing months are replaced in place,
data\estimates\2026\2026-12.csv           new months go to a <year> folder
data\invoices\...                         same layout
data\review\                              rows that need a manual look
```

**Known limitations of the data:**
- Joist links estimates and invoices to clients **by name only**. A client whose name is spelled
  differently is counted as a different client, and some names on estimates/invoices are not in the
  clients export ("orphans", listed in `data\review\`).
- An estimate or invoice **deleted in Joist stays in the database**.
- Invoicing before 2022 is incomplete in Joist; payments are recorded reliably from 2022. The
  dashboard shows these caveats.

---

## First-time setup (new PC)

1. Install **Docker Desktop** and **Python 3.12+**.
2. Install the packages and the browser used for the downloads:
   ```
   cd scripts
   pip install -r requirements.txt
   python -m playwright install chromium
   ```
3. Create the three private files (never commit them):
   - `.env` (copy `.env.example`): database user, password, name, port
   - `scripts\config.ini`: the same database settings
     (`[DATABASE] DB_USER, DB_PASSWORD, DB_HOST=localhost, DB_PORT, DB_NAME`, `[PATHS] BASE_DIR`)
   - `scripts\joist.ini`: `[JOIST] URL, EMAIL, PASSWORD`
4. Start the database and dashboard: `docker compose up -d`.
   The tables are created automatically.
5. Put the historical Joist CSVs in `data\` (layout above) and load them:
   `python load_history.py` (from `scripts\`).
6. Register the weekly task (PowerShell, from the project folder):
   ```powershell
   $root = (Get-Location).Path
   $action = New-ScheduledTaskAction -Execute "cmd.exe" -Argument "/c `"$root\weekly_job.bat`"" -WorkingDirectory $root
   $trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Sunday -At "23:00"
   $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Hours 1)
   $principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive
   Register-ScheduledTask -TaskName "CreativeFloors Weekly Refresh" -Action $action -Trigger $trigger -Settings $settings -Principal $principal
   ```

**Database commands:** `docker compose up -d` (start), `docker compose down` (stop; the data is kept).
After changing the dashboard code: `docker compose up -d --build dashboard`.

---

## Files

| File | Purpose |
|---|---|
| `weekly_job.bat` | The scheduled job: download, then load, then refresh the dashboard (no pauses, logs to `logs\weekly_job.log`) |
| `refresh.bat` | Manual: load the CSVs already in `data\` and refresh the dashboard |
| `docker-compose.yml`, `db\init\01_schema.sql` | Database (PostgreSQL) and dashboard containers; table definitions |
| `dashboard\` | The dashboard (Streamlit), reads the database read-only |
| `scripts\joist_export.py` | Downloads the CSVs from Joist |
| `scripts\joist_selectors.ini` | Where to click on Joist's pages (edit this if Joist changes its site) |
| `scripts\load_history.py` | Loads the CSVs into the database |
| `scripts\ingest_data.py` | Name-cleaning helpers used by `load_history.py` |
| `scripts\anonymize.py` | Client codes (`CLIENT_00042`) and the `data\review\` files |
| `scripts\exports.py` | Customer / lead / all-clients lists |
| `CLAUDE.md` | Technical notes for Claude Code |

**Private, never committed** (enforced by `.gitignore`): `data\`, `logs\`, `.env`,
`scripts\config.ini`, `scripts\joist.ini`, `scripts\.joist_session\`.
