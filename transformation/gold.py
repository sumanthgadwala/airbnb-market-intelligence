"""
gold.py - Phase 4: Silver (DuckDB) -> DuckDB SQL -> Gold (DuckDB).

It:
  1. opens the DuckDB database warehouse/airbnb_warehouse.duckdb (Silver was written there by silver.py)
  2. runs the SQL in sql/gold_transformations.sql and stores every Gold table in the schema "gold"
     (star schema: 3 fact tables + 3 dimensions, plus KPI and trend tables)
  3. checks the Gold row counts against Silver
  4. writes the full reconciliation report (downloaded -> Bronze -> valid / invalid -> Silver -> Gold)
  5. exports the star-schema tables as Parquet to output/powerbi_export/ for Power BI
No cloud is needed for this step: everything runs on your laptop.

Run it from the project folder:
    python -m transformation.gold
"""
import duckdb
import pandas as pd

from config import settings

SQL_FILE = settings.PROJECT_ROOT / "sql" / "gold_transformations.sql"
SILVER_TABLES = ["listings", "calendar", "reviews", "neighbourhoods"]
GOLD_TABLES = ["fact_listings", "fact_calendar", "fact_reviews", "dim_date", "dim_neighbourhood", "dim_room_type",
               "market_kpis", "availability_by_month", "reviews_by_month"]
POWERBI_TABLES = ["fact_listings", "fact_calendar", "fact_reviews", "dim_date", "dim_neighbourhood", "dim_room_type"]


def count(con, table):
    return con.execute(f"SELECT count(*) FROM {table}").fetchall()[0][0]


def main():
    if not settings.DUCKDB_FILE.exists():
        raise SystemExit("The DuckDB database does not exist yet. Run Phase 3 first: python -m transformation.silver")
    print(f"Opening the DuckDB database: {settings.DUCKDB_FILE.relative_to(settings.PROJECT_ROOT)}")
    con = duckdb.connect(str(settings.DUCKDB_FILE))
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    con.execute("CREATE SCHEMA IF NOT EXISTS audit")

    # 1. the SQL file reads silver_listings, silver_calendar, ... -> temporary views on the silver schema
    for t in SILVER_TABLES:
        con.execute(f"CREATE OR REPLACE TEMP VIEW silver_{t} AS SELECT * FROM silver.{t}")

    # 2. run the Gold SQL; "USE gold" makes every new table land in the gold schema
    print("\nRunning sql/gold_transformations.sql with DuckDB ...")
    con.execute("USE gold")
    con.execute(SQL_FILE.read_text(encoding="utf-8"))
    for t in GOLD_TABLES:
        print(f"  gold.{t}: {count(con, 'gold.' + t):,} rows")

    # 3. Gold checks: nothing lost between Silver and Gold
    checks = pd.DataFrame([
        {"check": "fact_listings rows = silver listings rows",
         "ok": count(con, "gold.fact_listings") == count(con, "silver.listings")},
        {"check": "fact_calendar rows = silver calendar rows",
         "ok": count(con, "gold.fact_calendar") == count(con, "silver.calendar")},
        {"check": "fact_reviews rows = silver reviews rows",
         "ok": count(con, "gold.fact_reviews") == count(con, "silver.reviews")},
        {"check": "every calendar and review date is in dim_date",
         "ok": con.execute("SELECT (SELECT count(*) FROM gold.fact_calendar WHERE date_key NOT IN (SELECT date_key FROM gold.dim_date))"
                           " + (SELECT count(*) FROM gold.fact_reviews WHERE date_key NOT IN (SELECT date_key FROM gold.dim_date))"
                           ).fetchall()[0][0] == 0},
        {"check": "every listing has a neighbourhood and a room type",
         "ok": con.execute("SELECT count(*) FROM gold.fact_listings "
                           "WHERE neighbourhood_key IS NULL OR room_type_key IS NULL").fetchall()[0][0] == 0},
        {"check": "Market_KPIs city total = fact_listings rows",
         "ok": con.execute("SELECT total_listings FROM gold.market_kpis WHERE level = 'City'").fetchall()[0][0]
               == count(con, "gold.fact_listings")},
    ])

    # 4. Full reconciliation report: downloaded -> Bronze -> valid / invalid -> Silver -> Gold
    ingestion = pd.read_csv(settings.LOG_DIR / f"ingestion_log_{settings.SNAPSHOT_DATE}.csv")
    ingestion["table"] = ingestion["file"].str.replace(".csv.gz", "", regex=False)
    silver = con.execute("SELECT * FROM audit.reconciliation_silver").df()
    report = ingestion[["table", "records_downloaded", "records_in_bronze"]].merge(
        silver[["table", "valid_rows", "invalid_rows", "rows_in_silver"]], on="table", how="inner")
    gold_tables = {"listings": "fact_listings", "calendar": "fact_calendar", "reviews": "fact_reviews"}
    report["gold_table"] = report["table"].map(gold_tables)
    report["rows_in_gold"] = report["gold_table"].map(lambda t: count(con, "gold." + t))
    con.register("report_df", report)
    con.execute("CREATE OR REPLACE TABLE audit.reconciliation_report AS SELECT * FROM report_df")
    con.unregister("report_df")
    report.to_csv(settings.LOG_DIR / "reconciliation_report.csv", index=False)

    # 5. Export the star schema for Power BI (and the KPI table as CSV)
    settings.POWERBI_EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    for t in POWERBI_TABLES:
        target = settings.POWERBI_EXPORT_DIR / f"{t}.parquet"
        con.execute(f"COPY gold.{t} TO '{target.as_posix()}' (FORMAT parquet)")
    kpi_csv = settings.POWERBI_EXPORT_DIR / "market_kpis.csv"
    con.execute(f"COPY gold.market_kpis TO '{kpi_csv.as_posix()}' (HEADER, DELIMITER ',')")
    print(f"\nExported {len(POWERBI_TABLES)} star-schema tables for Power BI to output/powerbi_export/")

    print("\n================ GOLD CHECKS ================")
    print(checks.to_string(index=False))
    print("\n================ RECONCILIATION REPORT ================")
    print(report.to_string(index=False))
    print("\n================ MARKET KPIs: BERLIN AND ROOM TYPES ================")
    print(con.execute("""
        SELECT name, total_listings, listings_with_price, avg_listed_price_eur, median_listed_price_eur,
               avg_reviews_per_listing, avg_share_calendar_days_available
        FROM gold.market_kpis WHERE level IN ('City', 'Room type') ORDER BY level_order, total_listings DESC
    """).df().to_string(index=False))
    print("\n================ TABLES IN THE DUCKDB DATABASE ================")
    print(con.sql("SELECT schema_name, table_name, estimated_size AS approx_rows FROM duckdb_tables() "
                  "ORDER BY 1, 2").df().to_string(index=False))
    print("\nNote: listed price is what hosts ask, not money earned; 'available' days are open in the calendar,"
          "\nso unavailable days can be booked OR blocked by the host. Neither is occupancy or revenue.")
    con.close()
    print("\nPHASE 4 DONE: GOLD IS READY (in DuckDB)" if checks["ok"].all() else "\nPROBLEM: a Gold check failed")


if __name__ == "__main__":
    main()
