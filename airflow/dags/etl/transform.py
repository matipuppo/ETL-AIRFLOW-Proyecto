import os
import pandas as pd

CSV_PATH = os.getenv("CSV_PATH", "/opt/ingest/data/csv")
EXTRACTED_PATH = os.path.join(CSV_PATH, "crypto_btc.csv")
TRANSFORMED_PATH = os.path.join(CSV_PATH, "crypto_btc_transformed.csv")

def unify_schema(api_df: pd.DataFrame, csv_df: pd.DataFrame):
    target_cols = ["fecha", "BTC_USD"]

    if set(target_cols).issubset(api_df.columns):
        api_df = api_df[target_cols].copy()
    else:
        api_df = api_df.copy()

    if not csv_df.empty:
        csv_df = csv_df.reindex(columns=target_cols, fill_value=None)
        merged = pd.concat([api_df, csv_df], ignore_index=True)
    else:
        merged = api_df

    # Limpieza completa después de unir
    merged["fecha"] = pd.to_datetime(merged["fecha"], errors="coerce")
    merged["BTC_USD"] = pd.to_numeric(merged["BTC_USD"], errors="coerce").round(2)
    merged.dropna(inplace=True)

    merged = merged.sort_values("fecha").reset_index(drop=True)
    return merged

def transform():
    print(">>> Ejecutando transform() desde DAG")

    # Cargar datos nuevos desde la API
    api_df = pd.read_csv(EXTRACTED_PATH)

    # Cargar histórico si existe y limpiar antes de unir
    try:
        csv_df = pd.read_csv(TRANSFORMED_PATH)
        csv_df.dropna(inplace=True)
    except FileNotFoundError:
        csv_df = pd.DataFrame()

    # Unificar y limpiar
    df = unify_schema(api_df, csv_df)

    # Guardar CSV transformado
    df.to_csv(TRANSFORMED_PATH, index=False)
    print(f"Archivo transformado guardado en {TRANSFORMED_PATH}")
