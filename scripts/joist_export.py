"""
Download the Joist CSV exports into data/ - step 1 of the weekly job (step 2 is load_history.py).

    python joist_export.py                  # current month (+ previous month in days 1-7) + clients
    python joist_export.py --month 2026-11  # one specific month (+ clients)
    python joist_export.py --headed         # show the browser (first runs / debugging)
    python joist_export.py --dry-run        # download + validate, do not replace any file

Credentials: scripts/joist.ini  [JOIST] URL, EMAIL, PASSWORD   (git-ignored)
Selectors:   scripts/joist_selectors.ini                       (no secrets)
Session:     scripts/.joist_session/state.json                 (git-ignored; reused to skip login)

All-or-nothing: every file is downloaded to a staging folder and validated first (Joist header,
not fewer rows than the file it replaces). Only when ALL pass are the data files replaced.
Exit code 0 = success, 1 = nothing was changed.

Privacy: export URLs carry a permanent auth_token - they are never logged. Logs hold counts only.
"""
import argparse
import configparser
import csv
import logging
import os
import re
import shutil
import sys
from datetime import date, datetime
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import TimeoutError as PWTimeout, sync_playwright

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
DATA = ROOT / 'data'
SESSION_FILE = SCRIPTS / '.joist_session' / 'state.json'
LINK_MONTH = re.compile(r'/(estimates|invoices)/export/(\d{4})/(\d{1,2})\.csv')

REQUIRED_HEADER = {
    'estimates': ['Estimate #', 'Client Name', 'Total', 'Date Issued'],
    'invoices': ['Invoice #', 'Client Name', 'Total', 'Date Issued'],
    'clients': ['Name', 'Email Address', 'Joist Client ID'],
}
MIN_ROW_RATIO = 0.9          # new file must have >= 90% of the rows of the file it replaces
TIMEOUT_MS = 30_000

log = logging.getLogger('joist_export')


class ExportError(Exception):
    pass


# ---------------------------------------------------------------- config
def load_ini(name):
    path = SCRIPTS / name
    if not path.exists():
        raise ExportError(f'{name} not found in {SCRIPTS}')
    cfg = configparser.ConfigParser(interpolation=None)
    cfg.read(path, encoding='utf-8')
    return cfg


def months_to_export(today, month_arg):
    if month_arg:
        y, m = (int(x) for x in month_arg.split('-'))
        return [(y, m)]
    months = [(today.year, today.month)]
    if today.day <= 7:  # first week: re-export the previous month once more (late changes)
        months.insert(0, (today.year - 1, 12) if today.month == 1 else (today.year, today.month - 1))
    return months


# ---------------------------------------------------------------- files
def target_path(entity, year, month):
    """Replace the file where it already is (e.g. data/estimates/old/2026-11.csv), else use <year>/."""
    name = f'{year}-{month}.csv'
    existing = sorted((DATA / entity).rglob(name))
    if len(existing) > 1:
        raise ExportError(f'{entity}: {len(existing)} files named {name} under data/{entity} - keep one')
    return existing[0] if existing else DATA / entity / str(year) / name


def read_header_and_count(path):
    text = path.read_text(encoding='utf-8-sig', errors='replace')
    if not text.strip():
        return [], 0
    first = text.splitlines()[0]
    delim = '\t' if first.count('\t') > first.count(',') else ','
    rows = list(csv.reader(text.splitlines(keepends=True), delimiter=delim))
    rows = [r for r in rows if any(c.strip() for c in r)]
    return rows[0], len(rows) - 1


def validate(entity, staged, target):
    header, n_new = read_header_and_count(staged)
    joined = ' | '.join(header)
    missing = [c for c in REQUIRED_HEADER[entity] if c not in joined]
    if missing:
        raise ExportError(f'{staged.name}: not a Joist {entity} export (missing columns {missing})')
    n_old = read_header_and_count(target)[1] if target.exists() else 0
    if n_new < n_old * MIN_ROW_RATIO:
        raise ExportError(f'{target.name}: new export has {n_new} rows, current file has {n_old} - '
                          f'looks incomplete, not replacing')
    return n_new, n_old


# ---------------------------------------------------------------- browser
def logged_in_page(browser, joist, sel):
    site = urlparse(joist['URL'])
    origin = f'{site.scheme}://{site.netloc}'
    ctx = browser.new_context(accept_downloads=True,
                              storage_state=str(SESSION_FILE) if SESSION_FILE.exists() else None)
    ctx.set_default_timeout(TIMEOUT_MS)
    page = ctx.new_page()
    page.goto(origin + sel['DOCUMENTS']['estimates_path'])
    # Don't wait for 'networkidle': with a visible browser Joist keeps polling and it never comes.
    # Wait for whichever appears first: the login form or the estimates Export button.
    password, export = sel['LOGIN']['password'], sel['DOCUMENTS']['export_button']
    page.locator(f'{password}, {export}').first.wait_for()
    if page.locator(password).count():
        log.info('Session expired or missing - logging in')
        if page.url.rstrip('/') != joist['URL'].rstrip('/'):
            page.goto(joist['URL'])
        page.locator(sel['LOGIN']['email']).first.fill(joist['EMAIL'])
        page.locator(sel['LOGIN']['password']).first.fill(joist['PASSWORD'])
        page.locator(sel['LOGIN']['submit']).first.click()
        # logged in = the password field is gone (wrong password keeps us on the form -> timeout)
        page.locator(password).first.wait_for(state='detached', timeout=60_000)
        page.goto(origin + sel['DOCUMENTS']['estimates_path'])
        page.locator(export).first.wait_for()
        SESSION_FILE.parent.mkdir(exist_ok=True)
        ctx.storage_state(path=str(SESSION_FILE))
        log.info('Logged in, session saved')
    else:
        log.info('Reused saved session')
    return ctx, page, origin


def month_links(page, origin, sel, entity):
    """Open the Export dialog and return {(year, month): url}. URLs are never logged."""
    page.goto(origin + sel['DOCUMENTS'][f'{entity}_path'])
    page.locator(sel['DOCUMENTS']['export_button']).first.click()
    links = page.locator(sel['DOCUMENTS']['month_link'])
    links.first.wait_for()
    found = {}
    for href in links.evaluate_all('els => els.map(e => e.href)'):
        m = LINK_MONTH.search(href or '')
        if m and m.group(1) == entity:
            found[(int(m.group(2)), int(m.group(3)))] = href
    page.keyboard.press('Escape')
    log.info('%s: export dialog lists %d months', entity, len(found))
    return found


def download_month(ctx, url, dest):
    resp = ctx.request.get(url, timeout=120_000)
    if not resp.ok:
        raise ExportError(f'{dest.name}: download failed with HTTP {resp.status}')
    dest.write_bytes(resp.body())


def download_clients(page, origin, sel, dest):
    page.goto(origin + sel['CLIENTS']['clients_path'])
    page.locator(sel['CLIENTS']['menu_button']).first.click()
    with page.expect_download(timeout=180_000) as dl:
        page.locator(sel['CLIENTS']['export_item']).first.click()
    dl.value.save_as(dest)


# ---------------------------------------------------------------- main
def run(args):
    joist = load_ini('joist.ini')['JOIST']
    for key in ('URL', 'EMAIL', 'PASSWORD'):
        if not joist.get(key, '').strip():
            raise ExportError(f'joist.ini: [JOIST] {key} is empty')
    sel = load_ini('joist_selectors.ini')
    months = months_to_export(date.today(), args.month)

    staging = DATA / f'.staging_{datetime.now():%Y%m%d_%H%M%S}'
    staging.mkdir(parents=True)
    plan = []  # (entity, staged_file, target_file)
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=not args.headed)
            page, step = None, 'login'
            try:
                ctx, page, origin = logged_in_page(browser, joist, sel)
                for entity in ('estimates', 'invoices'):
                    step = f'{entity} export dialog'
                    links = month_links(page, origin, sel, entity)
                    for y, m in months:
                        if (y, m) not in links:
                            today = date.today()
                            if not args.month and (y, m) == (today.year, today.month):
                                # a brand-new month (e.g. the 1st) may not be listed yet: not an error
                                log.warning('%s: %d-%d not listed yet in Joist - skipped', entity, y, m)
                                continue
                            raise ExportError(f'{entity}: {y}-{m} not listed in the Joist export dialog')
                        step = f'{entity} {y}-{m} download'
                        staged = staging / f'{entity}_{y}-{m}.csv'
                        download_month(ctx, links[(y, m)], staged)
                        plan.append((entity, staged, target_path(entity, y, m)))
                step = 'clients export'
                staged = staging / 'Clients.csv'
                download_clients(page, origin, sel, staged)
                plan.append(('clients', staged, DATA / 'clients' / 'Clients.csv'))
                ctx.storage_state(path=str(SESSION_FILE))  # keep the session fresh
            except PWTimeout:
                where = ''
                if page is not None:
                    shot = ROOT / 'logs' / f'joist_export_failed_{datetime.now():%Y%m%d_%H%M%S}.png'
                    shot.parent.mkdir(exist_ok=True)
                    page.screenshot(path=str(shot))  # may contain client data -> logs/ is git-ignored
                    where = f'; screenshot: {shot.relative_to(ROOT)}'
                raise ExportError(f'timed out at step "{step}" (page element not found or '
                                  f'wrong password){where}') from None
            finally:
                browser.close()

        # validate everything before touching any data file
        for entity, staged, target in plan:
            n_new, n_old = validate(entity, staged, target)
            log.info('OK  %-9s %-40s %6d rows (current file: %d)',
                     entity, str(target.relative_to(ROOT)), n_new, n_old)

        if args.dry_run:
            log.info('Dry run - no files replaced')
            return
        for _, staged, target in plan:
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(staged, target)
        log.info('Replaced %d files', len(plan))
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description='Download Joist CSV exports into data/')
    p.add_argument('--month', help='YYYY-M, export only this month (default: current, + previous in days 1-7)')
    p.add_argument('--headed', action='store_true', help='show the browser window')
    p.add_argument('--dry-run', action='store_true', help='download and validate only')
    args = p.parse_args()
    if args.month and not re.fullmatch(r'\d{4}-\d{1,2}', args.month):
        p.error('--month must look like 2026-11')

    (ROOT / 'logs').mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s',
        handlers=[logging.StreamHandler(sys.stdout),
                  logging.FileHandler(ROOT / 'logs' / f'joist_export_{date.today():%Y-%m-%d}.log',
                                      encoding='utf-8')])
    try:
        run(args)
    except ExportError as e:
        log.error('EXPORT FAILED - no data files were changed: %s', e)
        sys.exit(1)
    except Exception as e:  # never print the exception text: Playwright errors can echo URLs/tokens
        hint = ' (the browser window was closed or crashed)' if e.__class__.__name__ == 'TargetClosedError' else ''
        log.error('EXPORT FAILED - no data files were changed: unexpected %s%s', e.__class__.__name__, hint)
        sys.exit(1)


if __name__ == '__main__':
    main()
