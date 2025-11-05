import os
import requests
import pandas as pd

# URL de la API pública de criptomonedas (Coindesk)
API_URL = os.getenv("API_URL", "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT")

# Ruta donde van los CSV
CSV_PATH = os.getenv("CSV_PATH", "/opt/ingest/data/csv")

# Función para traer los datos desde la API de criptomonedas
def fetch_api():
    r = requests.get(API_URL, timeout=30)
    r.raise_for_status()
    data = r.json()

    df = pd.DataFrame([{
        "fecha": pd.Timestamp.now(),
        "BTC_USD": float(data["price"])
    }])
    return df


# Función para listar archivos CSV existentes
def list_csv_files():
    if not os.path.isdir(CSV_PATH):
        return []
    return [os.path.join(CSV_PATH, f) for f in os.listdir(CSV_PATH) if f.lower().endswith(".csv")]

# Función para leer múltiples CSVs en un solo DataFrame
def read_csvs():
    files = list_csv_files()
    frames = []
    for f in files:
        try:
            df = pd.read_csv(f)
            df["__source_file"] = os.path.basename(f)
            frames.append(df)
        except Exception as e:
            print(f"[WARN] CSV {f} no legible: {e}")
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
