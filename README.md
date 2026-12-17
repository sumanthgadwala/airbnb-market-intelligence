# Airbnb Market Intelligence: Berlin

An end-to-end data pipeline for the Berlin Airbnb market, built with the Medallion Architecture
(Bronze, Silver, Gold). The raw files are stored in Azure Data Lake Storage Gen2, cleaned and modelled
in DuckDB, and shown in a 5-page Power BI dashboard.

Individual project for *Big Data & Business Intelligence* (BST-CS4BD-08), SRH University. Author: Sumanth Gadwala.

## Data sources

| Source | What | How it is collected |
|---|---|---|
| [Inside Airbnb](https://insideairbnb.com/get-the-data/) (CC BY 4.0) | Berlin snapshot of 19 September 2026: listings, calendar, reviews, neighbourhoods (GeoJSON) | file download (HTTPS) |
| [Open-Meteo historical weather API](https://open-meteo.com/) | daily weather for Berlin city centre, 2016-01-01 to 2026-09-18 | REST API, no key needed (see `WEATHER_API.md`) |

## Architecture

**Data pipeline diagram (Miro):** [open the diagram](https://miro.com/app/board/uXjVEDQQpxk=/?moveToWidget=3458764693638015308)

| Layer | Where it lives | What it holds |
|---|---|---|
| Bronze | Azure Data Lake Gen2, container `airbnb-project` | the original files exactly as downloaded, one folder per source and snapshot date |
| Silver | DuckDB, schema `silver` | cleaned, typed rows that passed every quality rule |
| Quarantine | DuckDB, schema `quarantine` | rows that failed a rule, with the reason |
| Gold | DuckDB, schema `gold` | star schema (4 fact tables, 3 dimensions) and summary tables for Power BI |
| Audit | DuckDB, schema `audit` | quality and reconciliation reports |

The DuckDB database is `warehouse/airbnb_warehouse.duckdb`. It is rebuilt by the pipeline and is not uploaded to GitHub.

### Folders in Azure

```
airbnb-project/
|-- bronze/
|   |-- inside_airbnb/2026-09-19/   listings.csv.gz, calendar.csv.gz, reviews.csv.gz, neighbourhoods.geojson
|   |-- open_meteo/2026-09-19/      berlin_daily_weather.json
|   `-- openstreetmap/              empty, kept for a later extension
`-- logs/                           ingestion logs: source URL, time, row count, size, SHA-256 fingerprint
```

## Project structure

| Folder / file | What it does |
|---|---|
| `config/settings.py` | all settings in one place; reads the Azure secret from `.env` |
| `cloud/azure_storage.py` | connects to Azure, creates the folders, uploads, downloads and lists files |
| `cloud/cleanup_lake.py` | optional: removes old `silver/`, `gold/` and `quarantine/` folders from Azure (asks you to type DELETE) |
| `ingestion/airbnb_ingestion.py` | downloads the 4 Inside Airbnb files into Bronze and writes the ingestion log |
| `ingestion/weather_ingestion.py` | calls the Open-Meteo API, saves the JSON response into Bronze and writes the log |
| `validation/quality_checks.py` | the data quality rules |
| `transformation/silver.py` | Bronze -> quality checks -> Silver + quarantine (DuckDB) |
| `transformation/gold.py` | Silver -> Gold star schema, checks, reconciliation report, Parquet export |
| `transformation/weather.py` | weather data: Bronze -> Silver + quarantine -> Gold |
| `sql/gold_transformations.sql` | the DuckDB SQL that builds the Gold tables |
| `WEATHER_API.md` | details of the weather API source |
| `Airbnb_Berlin_Dashboard.pbix` | the Power BI dashboard (5 pages); open it with Power BI Desktop |
| `warehouse/` | the local DuckDB database (made by the pipeline, not uploaded) |
| `output/`, `logs/` | local files made by the pipeline (not uploaded) |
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

## Run the pipeline

Close Power BI and DBeaver first: DuckDB lets only one program write to the database at a time.

```powershell
python -m ingestion.airbnb_ingestion    # 1. Inside Airbnb files  -> Bronze (Azure)
python -m ingestion.weather_ingestion   # 2. Open-Meteo API       -> Bronze (Azure)
python -m transformation.silver         # 3. Bronze -> quality checks -> Silver + quarantine (DuckDB)
python -m transformation.gold           # 4. Silver -> Gold star schema (DuckDB)
python -m transformation.weather        # 5. weather Silver + Gold (needs gold.dim_date from step 4)
```

## Data volumes (snapshot of 19 September 2026)

| Table | Rows downloaded | Rows kept (Silver) | Rows quarantined |
|---|---:|---:|---:|
| listings | 12,376 | 12,367 | 9 |
| calendar | 4,517,243 | 4,513,958 | 3,285 |
| reviews | 708,768 | 701,994 | 6,774 |
| **Total** | **5,238,387** | **5,228,319** | **10,068 (0.2%)** |
| weather (days) | 3,914 | 3,914 | 0 |

The 138 Berlin neighbourhoods come from `neighbourhoods.geojson`.
Every step checks the reconciliation: rows downloaded = rows in Silver + rows in quarantine.

## Power BI dashboard

The dashboard file is `Airbnb_Berlin_Dashboard.pbix`. Power BI Desktop reads the Gold tables from the DuckDB file through the DuckDB ODBC driver (read-only):
8 tables, 9 relationships and 9 DAX measures.

| Page | What it shows |
|---|---|
| Market Overview | listings, hosts, median price, availability and rating at a glance |
| Pricing | listed prices by room type and price band |
| Location | listings and median price by borough and neighbourhood |
| Availability | share of calendar days open for booking, by month |
| Weather & Demand | average temperature and average reviews per calendar month |

Main findings:

- 12,367 listings from 7,918 hosts in 138 neighbourhoods.
- Median listed price: €129 per night (65.9% of listings show a price). Entire homes: €155, private rooms: €86.
- On average 44.2% of calendar days are open for booking.
- Reviews per calendar month rise with temperature (r = 0.87 over the 12 months). This is a correlation, not proof of cause.

## Limits

- Calendar availability shows days that are open for booking. It is not occupancy: a closed day can be booked or blocked by the host.
- Listed prices are asking prices, not realised booking revenue.
- Listing locations are approximate: Airbnb shifts them slightly for privacy.
- The data is one snapshot. Reviews are only a rough signal of stays.
- One weather point (city centre) describes the whole city.

## Security and privacy

- The Azure connection string is kept only in `.env`, which is listed in `.gitignore`. It is never in the code or on GitHub.
- No host names, review texts or reviewer names are kept in Silver or Gold (data minimisation).
- Power BI connects read-only to the database.

## Credits

Data from [Inside Airbnb](https://insideairbnb.com/) (CC BY 4.0) and weather data from [Open-Meteo.com](https://open-meteo.com/).