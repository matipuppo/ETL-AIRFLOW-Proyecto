from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import logging
import pandas as pd

from etl.extract import fetch_api, read_csvs
from etl.transform import unify_schema
from etl.load import load as run_load

# Rutas de trabajo
CSV_PATH = "/opt/ingest/data/csv"
EXTRACTED_FILE = f"{CSV_PATH}/crypto_btc.csv"
TRANSFORMED_FILE = f"{CSV_PATH}/crypto_btc_transformed.csv"

#Funciones del DAG

def extract():
    logging.info(">>> Ejecutando extract() desde DAG")
    df = fetch_api()
    df.to_csv(EXTRACTED_FILE, index=False)
    logging.info(f"Archivo guardado en {EXTRACTED_FILE}")

def transform():
    logging.info(">>> Ejecutando transform() desde DAG")
    api_df = pd.read_csv(EXTRACTED_FILE)
    csv_df = read_csvs()
    df = unify_schema(api_df, csv_df)
    df.to_csv(TRANSFORMED_FILE, index=False)
    logging.info(f"Archivo transformado guardado en {TRANSFORMED_FILE}")

def load():
    logging.info(">>> Ejecutando load() desde DAG")
    run_load()

#Definición del DAG

with DAG(
    dag_id="etl_api_csv_to_sql",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    t1 = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    t2 = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    t3 = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    t1 >> t2 >> t3