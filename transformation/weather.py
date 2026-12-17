"""
weather.py - the weather API data: Bronze (Azure) -> quality checks -> Silver (+ quarantine) -> Gold, in DuckDB.

It:
  1. reads the Open-Meteo JSON answer from Bronze in Azure (downloaded once into output/lake_cache/)
  2. checks that the expected fields are there, then turns the JSON into a table (one row per day)
  3. runs quality rules on every day; valid days -> silver.weather_daily,
     failed days (raw values + reason) -> quarantine.weather_daily
  4. checks the reconciliation: days in Bronze = days in Silver + days in quarantine  -> audit
  5. builds gold.fact_weather_daily (linked to gold.dim_date by date_key, like the other facts)
     and gold.weather_reviews_by_calendar_month (average weather and reviews per calendar month)
  6. exports fact_weather_daily as Parquet next to the other Power BI tables

Run it AFTER the Gold step (it needs gold.dim_date):
    python -m ingestion.weather_ingestion
    python -m transformation.weather
"""
import json

import duckdb
import pandas as pd

from cloud import azure_storage as az
from config import settings

LAKE_PATH = f"bronze/open_meteo/{settings.SNAPSHOT_DATE}/berlin_daily_weather.json"
CACHE_FILE = settings.OUTPUT_DIR / "lake_cache" / "bronze" / "open_meteo" / "berlin_daily_weather.json"

# Open-Meteo field -> Silver column
FIELDS = {
    "time": "date",
    "temperature_2m_mean": "temperature_mean_c",
    "temperature_2m_max": "temperature_max_c",
    "temperature_2m_min": "temperature_min_c",
    "precipitation_sum": "precipitation_mm",
    "sunshine_duration": "sunshine_seconds",
}
EXPECTED_UNITS = {"temperature_2m_mean": "°C", "precipitation_sum": "mm", "sunshine_duration": "s"}

# Full years used for the monthly comparison with reviews (the snapshot year is not complete)
FIRST_FULL_YEAR = 2016
LAST_FULL_YEAR = int(settings.SNAPSHOT_DATE[:4]) - 1


def save_table(con, schema, table, df):
    con.register("incoming", df)
    con.execute(f"CREATE OR REPLACE TABLE {schema}.{table} AS SELECT * FROM incoming")
    con.unregister("incoming")


def read_bronze():
    """Download the JSON from Bronze (once) and return it as a Python dict."""
    container = az.get_container()
    if az.lake_file_size(container, LAKE_PATH) is None:
        raise SystemExit(f"{LAKE_PATH} is not in Bronze. Run first: python -m ingestion.weather_ingestion")
    local = az.download_if_changed(container, LAKE_PATH, CACHE_FILE)
    return json.loads(local.read_text(encoding="utf-8"))


def to_table(data):
    """JSON -> one row per day. Stops if a field we need is missing (hard stop, nothing is loaded)."""
    daily = data.get("daily")
    if not isinstance(daily, dict):
        raise SystemExit("The weather file has no 'daily' block: stopping before anything is loaded.")
    missing = [f for f in FIELDS if f not in daily]
    if missing:
        raise SystemExit(f"The weather file is missing these fields: {missing}. Stopping before loading.")
    lengths = {f: len(daily[f]) for f in FIELDS}
    if len(set(lengths.values())) != 1:
        raise SystemExit(f"The weather fields have different lengths: {lengths}. Stopping before loading.")
    units = data.get("daily_units", {})
    for field, unit in EXPECTED_UNITS.items():
        if units.get(field) not in (None, unit):
            raise SystemExit(f"Unexpected unit for {field}: {units.get(field)} (expected {unit}).")
    return pd.DataFrame({FIELDS[f]: daily[f] for f in FIELDS})


def quality_rules(raw):
    """Typed table + the first rule each day fails (None = the day is valid)."""
    typed = pd.DataFrame({"date": pd.to_datetime(raw["date"], format="%Y-%m-%d", errors="coerce")})
    for col in list(FIELDS.values())[1:]:
        typed[col] = pd.to_numeric(raw[col], errors="coerce")

    t_mean, t_max, t_min = typed["temperature_mean_c"], typed["temperature_max_c"], typed["temperature_min_c"]
    rules = [  # (rule name, rows that FAIL the rule); a day gets the first rule it fails
        ("invalid date", typed["date"].isna()),
        ("duplicate date", typed["date"].duplicated(keep="first") & typed["date"].notna()),
        ("missing weather value", typed[list(FIELDS.values())[1:]].isna().any(axis=1)),
        ("temperature outside -40..45 °C", ~t_mean.between(-40, 45) | ~t_max.between(-40, 45) | ~t_min.between(-40, 45)),
        ("min, mean and max temperature out of order", (t_min > t_mean + 0.1) | (t_mean > t_max + 0.1)),
        ("precipitation outside 0..300 mm", ~typed["precipitation_mm"].between(0, 300)),
        ("sunshine outside 0..24 hours", ~typed["sunshine_seconds"].between(0, 86400)),
    ]
    reasons = pd.Series(pd.NA, index=typed.index, dtype="object")
    for name, failed in rules:
        reasons = reasons.mask(reasons.isna() & failed.fillna(False), name)
    return typed, reasons


def main():
    print(f"Reading {LAKE_PATH} ...")
    data = read_bronze()
    raw = to_table(data)
    typed, reasons = quality_rules(raw)
    ok = reasons.isna()
    silver = typed[ok].reset_index(drop=True)
    quarantine = raw[~ok].astype("string").assign(reject_reason=reasons[~ok].astype("string")).reset_index(drop=True)
    print(f"  {len(raw):,} days in Bronze: {len(silver):,} valid, {len(quarantine):,} to quarantine")

    if not settings.DUCKDB_FILE.exists():
        raise SystemExit("The DuckDB database does not exist yet. Run silver and gold first.")
    con = duckdb.connect(str(settings.DUCKDB_FILE))
    has_dim_date = con.execute("SELECT count(*) FROM information_schema.tables "
                               "WHERE table_schema = 'gold' AND table_name = 'dim_date'").fetchall()[0][0]
    if not has_dim_date:
        raise SystemExit("gold.dim_date is missing. Run first: python -m transformation.gold")
    for schema in ("silver", "quarantine", "audit", "gold"):
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

    # Silver and quarantine
    save_table(con, "silver", "weather_daily", silver)
    save_table(con, "quarantine", "weather_daily", quarantine)
    recon = pd.DataFrame([{
        "table": "weather_daily",
        "days_in_bronze": len(raw),
        "valid_rows": len(silver),
        "invalid_rows": len(quarantine),
        "rows_in_silver": con.execute("SELECT count(*) FROM silver.weather_daily").fetchall()[0][0],
    }])
    recon["reconciles"] = recon["days_in_bronze"] == recon["rows_in_silver"] + recon["invalid_rows"]
    save_table(con, "audit", "reconciliation_weather", recon)
    recon.to_csv(settings.LOG_DIR / "reconciliation_weather.csv", index=False)

    # Gold: one row per day, linked to dim_date. rainy_day_flag is 0/1 (not true/false), so Power BI can sum it.
    con.execute("""
        CREATE OR REPLACE TABLE gold.fact_weather_daily AS
        SELECT
            CAST(strftime(w.date, '%Y%m%d') AS INTEGER)      AS date_key,
            round(w.temperature_mean_c, 1)                   AS temperature_mean_c,
            round(w.temperature_max_c, 1)                    AS temperature_max_c,
            round(w.temperature_min_c, 1)                    AS temperature_min_c,
            round(w.precipitation_mm, 1)                     AS precipitation_mm,
            round(w.sunshine_seconds / 3600.0, 1)            AS sunshine_hours,
            CASE WHEN w.precipitation_mm >= 1 THEN 1 ELSE 0 END AS rainy_day_flag
        FROM silver.weather_daily AS w
        WHERE CAST(strftime(w.date, '%Y%m%d') AS INTEGER) IN (SELECT date_key FROM gold.dim_date)
        ORDER BY 1
    """)

    # Gold: average weather and reviews per calendar month, over the full years only
    con.execute(f"""
        CREATE OR REPLACE TABLE gold.weather_reviews_by_calendar_month AS
        WITH weather AS (
            SELECT d.month_number, any_value(d.month_name) AS month_name,
                   avg(w.temperature_mean_c)                                   AS avg_temperature_c,
                   sum(w.precipitation_mm) / count(DISTINCT d.year)            AS avg_rain_mm,
                   sum(w.rainy_day_flag) * 1.0 / count(DISTINCT d.year)        AS avg_rainy_days,
                   sum(w.sunshine_hours) / count(DISTINCT d.year)              AS avg_sunshine_hours
            FROM gold.fact_weather_daily AS w JOIN gold.dim_date AS d USING (date_key)
            WHERE d.year BETWEEN {FIRST_FULL_YEAR} AND {LAST_FULL_YEAR}
            GROUP BY 1
        ),
        reviews AS (
            SELECT d.month_number, count(*) * 1.0 / count(DISTINCT d.year) AS avg_reviews_per_month
            FROM gold.fact_reviews AS r JOIN gold.dim_date AS d USING (date_key)
            WHERE d.year BETWEEN {FIRST_FULL_YEAR} AND {LAST_FULL_YEAR}
            GROUP BY 1
        )
        SELECT w.month_number, w.month_name,
               round(w.avg_temperature_c, 1)   AS avg_temperature_c,
               round(w.avg_rain_mm, 1)         AS avg_rain_mm,
               round(w.avg_rainy_days, 1)      AS avg_rainy_days,
               round(w.avg_sunshine_hours, 0)  AS avg_sunshine_hours,
               round(r.avg_reviews_per_month)  AS avg_reviews_per_month
        FROM weather AS w LEFT JOIN reviews AS r USING (month_number)
        ORDER BY w.month_number
    """)

    # Checks
    count = lambda sql: con.execute(sql).fetchall()[0][0]  # noqa: E731
    silver_in_dim = count("SELECT count(*) FROM silver.weather_daily "
                          "WHERE CAST(strftime(date, '%Y%m%d') AS INTEGER) IN (SELECT date_key FROM gold.dim_date)")
    checks = pd.DataFrame([
        {"check": "days in Bronze = Silver + quarantine", "ok": bool(recon["reconciles"].iloc[0])},
        {"check": "fact_weather_daily rows = Silver days inside dim_date",
         "ok": count("SELECT count(*) FROM gold.fact_weather_daily") == silver_in_dim},
        {"check": "one row per day (no duplicate date_key)",
         "ok": count("SELECT count(*) - count(DISTINCT date_key) FROM gold.fact_weather_daily") == 0},
        {"check": "every weather day is in dim_date",
         "ok": count("SELECT count(*) FROM gold.fact_weather_daily "
                     "WHERE date_key NOT IN (SELECT date_key FROM gold.dim_date)") == 0},
        {"check": "12 calendar months in the comparison table",
         "ok": count("SELECT count(*) FROM gold.weather_reviews_by_calendar_month") == 12},
    ])
    outside = len(silver) - silver_in_dim

    # Parquet export, next to the other Power BI tables
    settings.POWERBI_EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    target = settings.POWERBI_EXPORT_DIR / "fact_weather_daily.parquet"
    con.execute(f"COPY gold.fact_weather_daily TO '{target.as_posix()}' (FORMAT parquet)")

    print("\n================ WEATHER RECONCILIATION ================")
    print(recon.to_string(index=False))
    if len(quarantine):
        print("\nQuarantined days by reason:")
        print(quarantine["reject_reason"].value_counts().to_string())
    if outside:
        print(f"\n{outside} valid days fall outside dim_date and are not in Gold.")
    print("\n================ WEATHER GOLD CHECKS ================")
    print(checks.to_string(index=False))
    print(f"\n================ AVERAGE MONTH, {FIRST_FULL_YEAR}-{LAST_FULL_YEAR} ================")
    table = con.execute("SELECT * FROM gold.weather_reviews_by_calendar_month").df()
    print(table.to_string(index=False))
    r = con.execute("SELECT corr(avg_temperature_c, avg_reviews_per_month) "
                    "FROM gold.weather_reviews_by_calendar_month").fetchall()[0][0]
    if r is not None:
        print(f"\nCorrelation between average temperature and reviews per calendar month: r = {r:.2f}")
        print("(12 points; reviews are a rough signal of stays, and a correlation does not prove a cause)")
    con.close()
    print("\nWEATHER IS IN SILVER AND GOLD (in DuckDB)" if checks["ok"].all() else "\nPROBLEM: a weather check failed")


if __name__ == "__main__":
    main()
