from typing import Dict, Any
import datetime
import logging

import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from sqlalchemy import create_engine
from sqlalchemy import String, Integer, Date, DECIMAL

from dataeng_project.backend.pipeline_log import insert_log_entry

# ---------- Configuration ----------
DATABASE_URL = "mysql+pymysql://root:root@localhost:3306/sales_db"
CSV_FILE_LOCATION = r"D:\Data Engineering\raw_sales_data.csv"

# SQLAlchemy engine — create once and reuse
engine = create_engine(DATABASE_URL, pool_pre_ping=True)

# Schemas for to_sql
RAW_SCHEMA = {
    'order_id': String(50),
    'transaction_date': Date,
    'product_name': String(100),
    'units_sold': Integer,
    'region': String(50),
    'price_per_unit': DECIMAL(10, 2),
    'customer_id': String(50)
}

TRANSFORMED_SCHEMA = {
    'order_id': String(50),
    'transaction_date': Date,
    'region': String(50),
    'total_revenue': DECIMAL(18, 2)
}

# Configure basic logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="ETL Pipeline API")


# ---------- Helper functions (modular) ----------
def log_info(message: str) -> None:
    payload = {
        'timestamp': datetime.datetime.now(),
        'log_level': 'INFO',
        'message': message
    }
    try:
        insert_log_entry(payload)
    except Exception:
        # Don't let logging failures break the pipeline — just log locally
        logger.exception("Failed to write log entry to DB")


def read_csv(file_location: str) -> pd.DataFrame:
    df = pd.read_csv(file_location)
    return df


def clean_raw_df(df: pd.DataFrame) -> pd.DataFrame:
    # Normalize price (remove commas) and convert to numeric
    df['price_per_unit'] = df['price_per_unit'].astype(str).str.replace(',', '', regex=False)
    df['price_per_unit'] = pd.to_numeric(df['price_per_unit'], errors='coerce')

    # Normalize date formats
    df['transaction_date'] = df['transaction_date'].astype(str).str.replace('/', '-', regex=False)
    df['transaction_date'] = pd.to_datetime(df['transaction_date'], errors='coerce').dt.date

    # Units sold: missing -> 0
    df['units_sold'] = df['units_sold'].fillna(0)
    # If units_sold may be float after reading, coerce to int safely
    try:
        df['units_sold'] = df['units_sold'].astype(int)
    except Exception:
        df['units_sold'] = pd.to_numeric(df['units_sold'], errors='coerce').fillna(0).astype(int)

    # Region default
    df['region'] = df['region'].fillna('Unknown')

    return df


def write_raw_table(df: pd.DataFrame) -> int:
    # Write cleaned raw data to DB (replace)
    df.to_sql('raw_data_table', con=engine, if_exists='replace', index=False, dtype=RAW_SCHEMA)
    return len(df)


def transform_and_aggregate(df: pd.DataFrame) -> pd.DataFrame:
    # Compute revenue per row (if revenue = units_sold * price_per_unit) — adjust as needed
    if 'units_sold' in df.columns and 'price_per_unit' in df.columns:
        df['row_revenue'] = df['units_sold'] * df['price_per_unit']
    else:
        df['row_revenue'] = df['price_per_unit']  # fallback
    # Aggregate: one row per (transaction_date, region) with total_revenue
    grouped = (
        df.groupby(['transaction_date', 'region'], as_index=False)
        .agg({'row_revenue': 'sum'})
        .rename(columns={'row_revenue': 'total_revenue'})
    )

    return grouped


def write_transformed_table(df: pd.DataFrame) -> int:
    # Ensure columns match expected schema order
    df_to_write = df[['transaction_date', 'region', 'total_revenue']].copy()

    # If you want an order_id column in the transformed table, you can create it here (e.g., UUID or composite key)
    # For now, we'll keep transformed table columns: transaction_date, region, total_revenue

    df_to_write.to_sql('transformed_data_table', con=engine, if_exists='replace', index=False, dtype=TRANSFORMED_SCHEMA)
    return len(df_to_write)


# ---------- API endpoints ----------
@app.post('/api/v1/run_pipeline')
def run_pipeline(file_location: str = CSV_FILE_LOCATION) -> Dict[str, Any]:
    try:
        # Test DB connection (raises if can't connect)
        with engine.connect() as conn:
            pass

        log_info('Pipeline started (POST /api/v1/run_pipeline)')

        # 1) Extract — read CSV
        raw_df = read_csv(file_location)
        log_info(f'Read CSV with {len(raw_df)} rows')

        # 2) Clean
        cleaned_df = clean_raw_df(raw_df)
        log_info('Cleaned raw DataFrame')

        # 3) Load raw table
        rows_raw = write_raw_table(cleaned_df)
        log_info(f'Wrote {rows_raw} rows to raw_data_table')

        # 4) Transform & aggregate
        transformed_df = transform_and_aggregate(cleaned_df)
        log_info(f'Aggregated into {len(transformed_df)} rows')

        # 5) Load transformed table
        rows_trans = write_transformed_table(transformed_df)
        log_info(f'Wrote {rows_trans} rows to transformed_data_table')

        return JSONResponse(content={'status': 'success', 'rows_raw': rows_raw, 'rows_transformed': rows_trans}, status_code=200)

    except Exception as exc:
        logger.exception('Pipeline failed')
        try:
            insert_log_entry({
                'timestamp': datetime.datetime.now(),
                'log_level': 'ERROR',
                'message': f'Pipeline failed: {exc}'
            })
        except Exception:
            logger.exception('Failed to write error log')

        raise HTTPException(status_code=500, detail=str(exc))


@app.get('/api/v1/transformed_data')
def get_transformed_data(limit: int = 1000) -> Any:
    try:
        # Validate DB connection
        with engine.connect() as conn:
            pass

        log_info('Fetching transformed data (GET /api/v1/transformed_data)')

        # Read transformed table with sensible ordering
        query = 'SELECT transaction_date, region, total_revenue FROM transformed_data_table ORDER BY transaction_date DESC'
        df = pd.read_sql(query, con=engine)

        df['transaction_date'] = df['transaction_date'].astype(str)

        # Limit rows for safety and return JSON
        if limit is not None:
            df = df.head(limit)

        return JSONResponse(content={'status': 'success', 'rows': df.to_dict(orient='records')}, status_code=200)

    except Exception as exc:
        logger.exception('Failed to fetch transformed data')
        try:
            insert_log_entry({
                'timestamp': datetime.datetime.now(),
                'log_level': 'ERROR',
                'message': f'Failed to fetch transformed data: {exc}'
            })
        except Exception:
            logger.exception('Failed to write error log')

        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/v1/pipeline_status")
def get_pipeline_status(limit: int = 1000) -> Any:
    try:
        with engine.connect() as conn:
            pass

        log_info('Fetching transformed data (GET /api/v1/pipeline_status)')

        query = 'SELECT * FROM pipeline_log_table ORDER BY run_time DESC LIMIT 20'
        df = pd.read_sql(query, con=engine)
        df['run_time'] = df['run_time'].astype(str)
        if limit is not None:
            df = df.head(limit)

        return JSONResponse(content={'status': 'success', 'rows': df.to_dict(orient='records')}, status_code=200)
    except Exception as exc:
        logger.exception('Failed to fetch pipeline data')
        try:
            insert_log_entry({
                'timestamp': datetime.datetime.now(),
                'log_level': 'ERROR',
                'message': f'Failed to fetch pipeline data: {exc}'
            })
        except Exception:
            logger.exception('Failed to write error log')

        raise HTTPException(status_code=500, detail=str(exc))


if __name__ == '__main__':
    get_transformed_data()
    get_pipeline_status()
