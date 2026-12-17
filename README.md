# Airbnb Market Intelligence: Berlin

An end-to-end data pipeline for Airbnb listings in Berlin, built with the Medallion Architecture (Bronze, Silver, Gold),
Azure Data Lake Storage Gen2 and a Power BI dashboard.

**Data:** Inside Airbnb, Berlin snapshot of 19 September 2026 (CC BY 4.0, https://insideairbnb.com/get-the-data/).

## Architecture

```
Inside Airbnb files  ->  Python ingestion  ->  Azure Data Lake Gen2 (bronze/)
                     ->  data quality checks (Pandas)  ->  silver/  +  quarantine/
                     ->  DuckDB SQL  ->  gold/  ->  Power BI Desktop
```

## Project structure

| Folder / file | What it does |
|---|---|
| `config/settings.py` | all settings; reads the Azure secret from `.env` |
| `cloud/azure_storage.py` | connect, create folders, upload, download, list files in Azure |
| `ingestion/` | download the data (Phase 2) |
| `validation/` | data quality checks (Phase 3) |
| `transformation/` | Silver and Gold steps (Phases 3-4) |
| `sql/` | DuckDB SQL for the Gold layer (Phase 4) |
| `output/`, `logs/` | local files made by the pipeline (not uploaded to GitHub) |
| `.env.example` | template for your secret `.env` file |

## Setup (Windows, VS Code terminal)

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env      # then paste your Azure connection string into .env
python -m cloud.azure_storage
```

The last command tests the Azure connection and creates the Data Lake folders.
