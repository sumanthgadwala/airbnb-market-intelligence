"""
settings.py - all project settings in one place.

Secrets (the Azure connection string) are NOT written here.
They are read from the file .env, which stays on your laptop and never goes to GitHub.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

# The project folder (the folder that contains main.py)
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Read the .env file and put its values into environment variables
load_dotenv(PROJECT_ROOT / ".env")

# ---------- Azure Data Lake Storage Gen2 ----------
AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
CONTAINER_NAME = os.getenv("AZURE_CONTAINER_NAME", "airbnb-project")

# Folders inside the Data Lake container: only the raw Bronze layer (and logs) lives in Azure
LAKE_FOLDERS = [
    "bronze/inside_airbnb",
    "bronze/openstreetmap",
    "bronze/open_meteo",
    "logs",
]

# ---------- Data source: Inside Airbnb (Berlin) ----------
CITY = "Berlin"
SNAPSHOT_DATE = "2026-09-19"  # date Inside Airbnb collected the data
INSIDE_AIRBNB_BASE_URL = f"https://data.insideairbnb.com/germany/be/berlin/{SNAPSHOT_DATE}"

# ---------- Local folders on your laptop ----------
OUTPUT_DIR = PROJECT_ROOT / "output"
LOG_DIR = PROJECT_ROOT / "logs"
OUTPUT_DIR.mkdir(exist_ok=True)
LOG_DIR.mkdir(exist_ok=True)

# ---------- Local DuckDB database: Silver, quarantine and Gold live here ----------
WAREHOUSE_DIR = PROJECT_ROOT / "warehouse"
WAREHOUSE_DIR.mkdir(exist_ok=True)
DUCKDB_FILE = WAREHOUSE_DIR / "airbnb_warehouse.duckdb"

# Gold tables exported as Parquet for Power BI (Power BI has no built-in DuckDB connector)
POWERBI_EXPORT_DIR = OUTPUT_DIR / "powerbi_export"
