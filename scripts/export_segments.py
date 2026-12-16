"""Write Google Ads Customer Match upload files (plain text, un-hashed):
  output/clients.csv     clients with >= 1 invoice
  output/no_clients.csv  clients with an estimate but no invoice

Format follows Customer_Match_Upload_Template_-_Contact_Information.csv:
  Email, First Name, Last Name, Country, Zip, Email, Phone
(the second Email column holds a client's second address, if any; Phone is E.164 +1).
All clients are US-based, so Country is "us". Values are lowercased and trimmed.

Run from inside scripts/:  python export_segments.py
Output contains PII (local use only; *.csv is git-ignored).
"""
import configparser
import csv
import re
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from ingest_data import db_url_from_config

BASE_DIR = Path(__file__).resolve().parent.parent
OUT_DIR = BASE_DIR / 'output'
HEADER = ['Email', 'First Name', 'Last Name', 'Country', 'Zip', 'Email', 'Phone']
COUNTRY = 'us'

# Names are matched trimmed + case-insensitive (join key is full_name, no client ID in documents).
NORM = "lower(btrim({}))"
HAS_INVOICE = f"EXISTS (SELECT 1 FROM invoices i WHERE {NORM.format('i.full_name')} = {NORM.format('c.full_name')})"
HAS_ESTIMATE = f"EXISTS (SELECT 1 FROM estimates e WHERE {NORM.format('e.full_name')} = {NORM.format('c.full_name')})"

SELECT = """
SELECT c.full_name, c.email_address, c.zip_postal_code, c.phone_mobile, c.phone_other
FROM clients c
WHERE {where}
ORDER BY c.full_name
"""

SEGMENTS = {
    'clients.csv': HAS_INVOICE,
    'no_clients.csv': f"{HAS_ESTIMATE} AND NOT {HAS_INVOICE}",
}

EMAIL_RE = re.compile(r'^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$')
SUFFIXES = {'jr', 'sr', 'ii', 'iii', 'iv'}


def clean(v):
    return '' if v is None or pd.isna(v) else str(v).strip()


def emails(raw):
    """Valid, distinct emails from a field that may hold several (comma/semicolon/space separated)."""
    out = []
    for part in re.split(r'[,;\s]+', clean(raw).lower()):
        part = part.strip('.<>()')
        if EMAIL_RE.match(part) and part not in out:
            out.append(part)
    return out


def split_name(full_name):
    """First token -> first name, last token -> last name ('John & Jane Smith' -> john, smith)."""
    words = [w for w in re.split(r'\s+', clean(full_name).lower().replace(',', ' ')) if w]
    words = [w for w in words if w.strip('.') not in SUFFIXES] or words
    if not words:
        return '', ''
    return words[0], (words[-1] if len(words) > 1 else '')


def zip5(raw):
    m = re.match(r'^\s*(\d{5})', clean(raw))
    return m.group(1) if m else ''


def phone_e164(*raws):
    for raw in raws:
        digits = re.sub(r'\D', '', clean(raw))
        if len(digits) == 11 and digits.startswith('1'):
            digits = digits[1:]
        if len(digits) == 10:
            return '+1' + digits
    return ''


def to_rows(df):
    rows, skipped = [], 0
    for r in df.itertuples(index=False):
        em = emails(r.email_address)
        first, last = split_name(r.full_name)
        zp = zip5(r.zip_postal_code)
        ph = phone_e164(r.phone_mobile, r.phone_other)
        # Google needs an email, a phone, or first + last + country + zip to match.
        if not em and not ph and not (first and last and zp):
            skipped += 1
            continue
        rows.append([em[0] if em else '', first, last, COUNTRY, zp,
                     em[1] if len(em) > 1 else '', ph])
    return rows, skipped


def main():
    config = configparser.ConfigParser()
    config.read('config.ini')
    engine = create_engine(db_url_from_config(config))
    OUT_DIR.mkdir(exist_ok=True)
    try:
        with engine.connect() as conn:
            for filename, where in SEGMENTS.items():
                df = pd.read_sql(text(SELECT.format(where=where)), conn)
                df = df.drop_duplicates(subset='full_name', keep='first')
                rows, skipped = to_rows(df)
                with open(OUT_DIR / filename, 'w', newline='', encoding='utf-8') as f:
                    w = csv.writer(f)
                    w.writerow(HEADER)
                    w.writerows(rows)
                print(f"{filename}: {len(rows)} rows "
                      f"(email {sum(1 for x in rows if x[0])}, phone {sum(1 for x in rows if x[6])}, "
                      f"zip {sum(1 for x in rows if x[4])}, 2nd email {sum(1 for x in rows if x[5])}), "
                      f"{skipped} skipped (nothing matchable)")
    finally:
        engine.dispose()


if __name__ == '__main__':
    main()
