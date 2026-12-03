import pandas as pd
import configparser
from pathlib import Path
from sqlalchemy import create_engine, text
from datetime import datetime
from anonymize import write_review_file


def db_url_from_config(config):
    """Build the PostgreSQL URL from a loaded ConfigParser."""
    db = config['DATABASE']
    return f"postgresql://{db['DB_USER']}:{db['DB_PASSWORD']}@{db['DB_HOST']}:{db['DB_PORT']}/{db['DB_NAME']}"

# Cleans problematic characters for the database
# Args: df = dataframe to clean
#       cols = string columns hand-picked for each df

def clean_df_cols(df, cols):
    # Define problematic characters to replace with space
    bad_chars = r'[\0\n\r\t\'"\\%_;]'  # Matches \0, \n, \r, \t, ', ", \, %, _, ;

    for col in cols:
        # Step 1: Handle NaN/None values by filling with an empty string
        # This prevents errors from .str accessor on non-string data
        df[col] = df[col].fillna('')

        # Step 2: Ensure the column is of string type
        df[col] = df[col].astype(str)

        # Step 3: Perform the cleaning operations
        df[col] = df[col].str.replace(bad_chars, ' ', regex=True).str.strip()

    return df

def ingest_estimate_invoice(df, table_name, config_path, date, logger):
    """
    Shared helper method to handle the core data ingestion logic,
    now accepting a DataFrame and logger directly.
    """
    config = configparser.ConfigParser()
    if not config.read(config_path):
        logger.error(f"Config file not found at {config_path}")
        raise FileNotFoundError(f"Config file not found at {config_path}")
    DB_USER = config['DATABASE']['DB_USER']
    DB_PASSWORD = config['DATABASE']['DB_PASSWORD']
    DB_HOST = config['DATABASE']['DB_HOST']
    DB_PORT = config['DATABASE']['DB_PORT']
    DB_NAME = config['DATABASE']['DB_NAME']
    DB_URL = f'postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}'

    column_mappings = {
        'estimates': {
            'Estimate #': 'estimate_number', 'Client Name': 'full_name', 'Subtotal': 'subtotal',
            'Tax': 'tax', 'Total': 'total', 'Date Issued': 'date_issued',
            'Date Created': 'date_created'
        },
        'invoices': {
            'Invoice #': 'invoice_number', 'Client Name': 'full_name', 'Subtotal': 'subtotal',
            'Total': 'total', 'Tax': 'tax', 'Date Issued': 'date_issued',
            'Date Created': 'date_created', 'Payment Received Less Refunds': 'payment_received_less_refunds'
        }
    }

    engine = create_engine(DB_URL)
    logger.info(f"Connected to database: {DB_URL.replace(DB_PASSWORD, '****')}")

    # Rename columns based on the table name
    df = df.rename(columns=column_mappings[table_name])
    logger.debug(f"Renamed columns in {table_name} DataFrame: {list(df.columns)}")

    # Ensure all required columns are present, fill missing with None
    required_columns = {
        'estimates': ['estimate_number', 'full_name', 'subtotal', 'tax', 'total', 'date_issued', 'date_created'],
        'invoices': ['invoice_number', 'full_name', 'subtotal', 'tax', 'total', 'date_issued', 'date_created',
                     'payment_received_less_refunds']
    }
    for col in required_columns[table_name]:
        if col not in df.columns:
            df[col] = None
            logger.warning(f"Missing column {col} in {table_name} DataFrame, filled with None")

    df['ingested_date'] = pd.to_datetime(date).date()
    logger.debug(f"Assigned ingested_date: {df['ingested_date'].iloc[0]} for {len(df)} {table_name} records")

    try:
        cols = ['full_name']
        df = clean_df_cols(df, cols)

        # Drop rows without a client name (would break the FK / name join)
        empty = df['full_name'] == ''
        if empty.any():
            logger.warning(f"Dropped {int(empty.sum())} {table_name} rows with empty full_name")
            df = df[~empty]

        # Idempotency: skip numbers already present in the file or in the DB,
        # so re-running the same month does not duplicate rows.
        number_col = 'estimate_number' if table_name == 'estimates' else 'invoice_number'
        before = len(df)
        df = df.drop_duplicates(subset=[number_col], keep='last')
        with engine.connect() as conn:
            existing = pd.read_sql(text(f"SELECT {number_col} FROM {table_name}"), conn)
        # Normalize so 187, '187' and 187.0 compare equal
        as_key = lambda s: pd.to_numeric(s, errors='coerce').astype('Int64').astype(str)
        existing_numbers = set(as_key(existing[number_col]))
        df = df[~as_key(df[number_col]).isin(existing_numbers)]
        skipped = before - len(df)
        if skipped:
            logger.info(f"Skipped {skipped} {table_name} rows already in the file twice or in the DB")

        if df.empty:
            logger.info(f"Nothing new to ingest into {table_name}")
            return
        df.to_sql(table_name, engine, if_exists='append', index=False, method='multi')
        logger.info(f"Ingested {len(df)} rows into {table_name}")
    except Exception as e:
        logger.error(f"Failed to write data to {table_name}: {str(e)}")
        raise
    finally:
        engine.dispose()

def ingest_clients_with_estimates(estimates, clients, config_path, ingestion_date, logger):
    # Load configuration
    config = configparser.ConfigParser()
    if not config.read(config_path):
        logger.error(f"Config file not found at {config_path}")
        raise FileNotFoundError(f"Config file not found at {config_path}")
    DB_USER = config['DATABASE']['DB_USER']
    DB_PASSWORD = config['DATABASE']['DB_PASSWORD']
    DB_HOST = config['DATABASE']['DB_HOST']
    DB_PORT = config['DATABASE']['DB_PORT']
    DB_NAME = config['DATABASE']['DB_NAME']
    DB_URL = f'postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}'
    base_dir = Path(config['PATHS']['BASE_DIR'])

    # Rename columns in clients to match PostgreSQL schema
    column_mappings = {
        'Name': 'full_name',
        'Email Address': 'email_address',
        'Phone (mobile)': 'phone_mobile',
        'Phone (other)': 'phone_other',
        'Address': 'address',
        'Address 2': 'address_2',
        'City': 'city',
        'State / Province': 'state_province',
        'Zip / Postal Code': 'zip_postal_code',
        'Private Notes': 'private_notes',
        '**(Do not change this) Joist Client ID': 'joist_client_id'
    }
    clients = clients.rename(columns=column_mappings)
    # print(clients.info())
    logger.debug(f"Renamed columns in clients DataFrame: {list(clients.columns)}")

    estimate_column_mappings = {
        'Estimate #': 'estimate_number', 'Client Name': 'full_name', 'Subtotal': 'subtotal',
        'Tax': 'tax', 'Total': 'total', 'Date Issued': 'date_issued',
        'Date Created': 'date_created'
    }
    estimates = estimates.rename(columns=estimate_column_mappings)

    # Populate join_date with the earliest date_created from estimates
    # print(estimates.info())
    join_dates = estimates.groupby('full_name')['date_created'].min().reset_index()
    # print(type(join_dates))
    print("***"*25)
    # print(join_dates.info())
    clients = clients.merge(join_dates, on='full_name', how='left')
    clients['join_date'] = pd.to_datetime(clients['date_created']).dt.date
    clients = clients.drop(columns=['date_created'], errors='ignore')
    logger.info(f"Populated join_date for {len(clients[~clients['join_date'].isna()])} clients")

    # Create engine
    try:
        engine = create_engine(DB_URL)
        logger.info(f"Connected to database: {DB_URL.replace(DB_PASSWORD, '****')}")
        # Load existing clients from database
        query = text("SELECT * FROM clients;")
        with engine.connect() as connection:
            db_clients = pd.read_sql(query, connection)
            logger.info(f"Retrieved {len(db_clients)} rows for clients")

            # Create sets for fast lookups
            db_names = set(db_clients['full_name'])
            client_names = set(clients['full_name'])

            # Find new full_names from estimates not in db_clients
            new_names = set(estimates['full_name']) - db_names
            logger.info(f"New clients: {len(new_names)}")

            # Check for case mismatches (names are written to a private review file, not the log)
            known_lower = {n.lower(): n for n in db_names.union(client_names)}
            mismatches = [(name, known_lower[name.lower()]) for name in new_names
                          if name.lower() in known_lower and known_lower[name.lower()] != name]
            if mismatches:
                logger.warning(f"Potential case mismatch for {len(mismatches)} full_name values")
                write_review_file(pd.DataFrame(mismatches, columns=['estimate_name', 'similar_known_name']),
                                  base_dir, 'clients_case_mismatch', logger)

            # Identify orphaned estimates
            orphaned_names = new_names - client_names
            logger.info(f"Estimates with orphaned clients: {len(orphaned_names)}")
            if orphaned_names:
                orphaned_df = estimates[estimates['full_name'].isin(orphaned_names)]
                logger.info(f"Orphaned estimate numbers: {', '.join(orphaned_df['estimate_number'].astype(str))}")
                write_review_file(orphaned_df[['estimate_number', 'full_name']],
                                  base_dir, 'estimates_orphaned', logger)

            # Identify full_names to insert
            insert_names = new_names & client_names
            if insert_names:
                # Select rows for insertion
                to_insert = clients[clients['full_name'].isin(insert_names)].copy()
                # Add ingested_date using ingestion_date parameter
                try:
                    to_insert['ingested_date'] = pd.to_datetime(ingestion_date).date()
                    logger.debug(f"Assigned ingested_date: {to_insert['ingested_date'].iloc[0]} for {len(to_insert)} clients")
                except ValueError as e:
                    logger.error(f"Invalid ingestion_date format: {str(e)}")
                    raise
                logger.debug(f"Inserting clients with full_names: {', '.join(to_insert['full_name'])}")
                cols = ['full_name', 'address', 'address_2', 'city', 'state_province', 'private_notes']
                to_insert = clean_df_cols(to_insert, cols)
                # emails: trim only -- the generic cleaner would turn '_' into a space
                to_insert['email_address'] = to_insert['email_address'].str.strip()
                try:
                    to_insert.to_sql('clients', engine, if_exists='append', index=False)
                    logger.info(f"Inserted {len(to_insert)} new clients")
                except Exception as e:
                    logger.error(f"Failed to insert clients: {str(e)}")
                    raise
        engine.dispose()

    except Exception as e:
        logger.error(f"Database error: {str(e)}")
        raise
