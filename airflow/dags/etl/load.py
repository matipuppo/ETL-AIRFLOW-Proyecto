import os
import pandas as pd
from sqlalchemy import create_engine, text
from datetime import datetime

# Cadena de conexión a Postgres
DB_URI = os.getenv("DB_URI", "postgresql+psycopg2://airflow:airflow@postgres:5432/airflow")
CSV_PATH = os.getenv("CSV_PATH", "/opt/ingest/data/csv")
TRANSFORMED_PATH = os.path.join(CSV_PATH, "crypto_btc_transformed.csv")

def ensure_crypto_table(engine):
    with engine.begin() as conn:
        conn.execute(text("""
        CREATE TABLE IF NOT EXISTS public.crypto_prices (
            id SERIAL PRIMARY KEY,
            fecha TIMESTAMP UNIQUE,
            btc_usd NUMERIC,
            btc_ars NUMERIC,
            ingested_at TIMESTAMP DEFAULT NOW()
        );
        """))

def upsert_crypto(engine, df: pd.DataFrame):
    if df.empty:
        print("[INFO] DataFrame vacío, no se insertan datos")
        return

    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS staging_crypto;"))
        conn.execute(text("CREATE TEMP TABLE staging_crypto (fecha TIMESTAMP, btc_usd NUMERIC);"))

        for _, row in df.iterrows():
            conn.execute(text("""
                INSERT INTO staging_crypto (fecha, btc_usd)
                VALUES (:fecha, :btc_usd)
            """), {
                "fecha": row["fecha"],
                "btc_usd": row["BTC_USD"]
            })

        conn.execute(text("""
        INSERT INTO public.crypto_prices (fecha, btc_usd)
        SELECT fecha, btc_usd FROM staging_crypto
        ON CONFLICT (fecha) DO UPDATE
        SET btc_usd = EXCLUDED.btc_usd,
            ingested_at = NOW();
        """))

def ensure_apis_table(engine):
    with engine.begin() as conn:
        conn.execute(text("""
        CREATE TABLE IF NOT EXISTS public.apis (
            id SERIAL PRIMARY KEY,
            api TEXT,
            description TEXT,
            auth TEXT,
            https TEXT,
            cors TEXT,
            category TEXT,
            ingested_at TIMESTAMP DEFAULT NOW()
        );
        """))

def insert_apis(engine, df: pd.DataFrame):
    if df.empty:
        print("[INFO] DataFrame vacío, no se insertan datos")
        return

    df.columns = [col.lower() for col in df.columns]
    df["ingested_at"] = datetime.utcnow()

    with engine.begin() as conn:
        for _, row in df.iterrows():
            conn.execute(text("""
                INSERT INTO public.apis (api, description, auth, https, cors, category, ingested_at)
                VALUES (:api, :description, :auth, :https, :cors, :category, :ingested_at)
            """), {
                "api": row["api"],
                "description": row["description"],
                "auth": row["auth"],
                "https": row["https"],
                "cors": row["cors"],
                "category": row["category"],
                "ingested_at": row["ingested_at"]
            })

def load():
    print(">>> Ejecutando load() desde DAG")
    engine = create_engine(DB_URI, future=True)

    # Cargar y procesar crypto_btc_transformed.csv
    if os.path.exists(TRANSFORMED_PATH):
        df_crypto = pd.read_csv(TRANSFORMED_PATH)
        df_crypto["fecha"] = pd.to_datetime(df_crypto["fecha"], errors="coerce")
        df_crypto["BTC_USD"] = pd.to_numeric(df_crypto["BTC_USD"], errors="coerce")
        df_crypto.dropna(inplace=True)
        df_crypto.drop_duplicates(subset=["fecha"], keep="last", inplace=True)
        ensure_crypto_table(engine)
        upsert_crypto(engine, df_crypto)

    # Cargar y procesar mis_datos.csv si existe
    apis_path = os.path.join(CSV_PATH, "mis_datos.csv")
    if os.path.exists(apis_path):
        df_apis = pd.read_csv(apis_path)
        ensure_apis_table(engine)
        insert_apis(engine, df_apis)