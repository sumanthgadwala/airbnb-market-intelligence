# Second source: Open-Meteo weather API

Inside Airbnb has no API, so the project adds a real REST API as a second source:
the **Open-Meteo historical weather API** (`https://archive-api.open-meteo.com/v1/archive`).
It is free for non-commercial use and needs **no API key**, so there is no secret to protect.

## What is requested

One GET request for Berlin city centre (latitude 52.52, longitude 13.405), daily values
from 2016-01-01 to the day before the snapshot (2026-09-18), time zone Europe/Berlin:

| API field | Unit | Silver column | Gold column |
|---|---|---|---|
| temperature_2m_mean | °C | temperature_mean_c | temperature_mean_c |
| temperature_2m_max | °C | temperature_max_c | temperature_max_c |
| temperature_2m_min | °C | temperature_min_c | temperature_min_c |
| precipitation_sum | mm | precipitation_mm | precipitation_mm, rainy_day_flag (1 if ≥ 1 mm) |
| sunshine_duration | s | sunshine_seconds | sunshine_hours |

## How it flows through the medallion layers

1. **Bronze (Azure)** - `python -m ingestion.weather_ingestion`
   calls the API (up to 3 tries on network errors, 429 or 5xx), saves the JSON exactly as
   received to `bronze/open_meteo/2026-09-19/berlin_daily_weather.json`, checks the size in
   Azure and writes `logs/ingestion_log_open_meteo_2026-09-19.csv` (URL, time, days, SHA-256).
2. **Silver + quarantine (DuckDB)** - `python -m transformation.weather`
   checks that all fields are present (hard stop if not), then applies the rules: valid date,
   no duplicate date, no missing value, temperatures between -40 and 45 °C and in the order
   min ≤ mean ≤ max, rain 0-300 mm, sunshine 0-24 h. Failed days go to `quarantine.weather_daily`
   with the reason; `audit.reconciliation_weather` proves days in Bronze = Silver + quarantine.
3. **Gold (DuckDB)** - same script:
   `gold.fact_weather_daily` (one row per day, `date_key` like the other facts, linked to
   `gold.dim_date`) and `gold.weather_reviews_by_calendar_month` (average weather and average
   reviews per calendar month, 2016-2025). Also exported to `output/powerbi_export/fact_weather_daily.parquet`.

## Run order

Close Power BI and DBeaver first (only one program may write to the DuckDB file).

```
python -m ingestion.weather_ingestion
python -m transformation.weather
```

The weather step needs `gold.dim_date`, so run it after `python -m transformation.gold`.
If you re-run gold later, run `python -m transformation.weather` again afterwards.

## Limits

- One weather point (city centre) describes the whole city, not each neighbourhood.
- Weather joins the data by date only. Reviews are a rough signal of stays, and a correlation
  between temperature and reviews does not prove that weather causes demand.
- The calendar covers future dates (Sep 2026 - Sep 2027), for which there is no observed weather.
