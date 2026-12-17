"""
silver.py - Phase 3: Bronze (Azure Data Lake) -> data quality checks -> Silver (+ quarantine) in DuckDB.

For each table (listings, calendar, reviews) it:
  1. reads the original file from Bronze in Azure (downloaded once into output/lake_cache/)
  2. checks the required columns exist, cleans the column names, keeps only the columns we need
     (no host names, review texts or reviewer names: data minimisation)
  3. converts the data types (numbers, dates, true/false) and handles missing values
  4. runs the quality rules from validation/quality_checks.py
  5. saves valid rows in the DuckDB database (schema "silver") and failed rows, with the reason,
     in the schema "quarantine"  ->  warehouse/airbnb_warehouse.duckdb
  6. checks the reconciliation:  rows in Bronze = rows in Silver + rows in quarantine
Only Bronze lives in Azure. Silver, quarantine and Gold live in the DuckDB database on your laptop.

Run it from the project folder:
    python -m transformation.silver
"""
import json

import duckdb
import pandas as pd

from cloud import azure_storage as az
from config import settings
from validation import quality_checks as qc

BRONZE_DIR = f"bronze/inside_airbnb/{settings.SNAPSHOT_DATE}"
CACHE_DIR = settings.OUTPUT_DIR / "lake_cache" / "bronze"
SNAPSHOT = pd.Timestamp(settings.SNAPSHOT_DATE)


# ---------- helpers ----------
def read_from_bronze(container, file_name):
    """Download a Bronze file from Azure (only if we do not have an identical-size copy yet)."""
    lake_path = f"{BRONZE_DIR}/{file_name}"
    local = CACHE_DIR / file_name
    lake_size = az.lake_file_size(container, lake_path)
    if lake_size is None:
        raise SystemExit(f"{lake_path} is not in Bronze. Run Phase 2 first: python -m ingestion.airbnb_ingestion")
    if local.exists() and local.stat().st_size == lake_size:
        print(f"  using cached copy of {lake_path}")
    else:
        print(f"  downloading {lake_path} from Azure ...")
        az.download_file(container, lake_path, local)
    return local


def clean_column_names(columns):
    """'Room Type ' -> 'room_type': lower case, no spaces, no dashes."""
    return [c.strip().lower().replace(" ", "_").replace("-", "_") for c in columns]


def read_csv_checked(path, table, wanted_columns):
    """Read only the columns we need, after checking that the required ones exist."""
    original_names = list(pd.read_csv(path, nrows=0).columns)
    cleaned_names = clean_column_names(original_names)
    qc.check_required_columns(cleaned_names, table)
    keep = [orig for orig, clean in zip(original_names, cleaned_names) if clean in wanted_columns]
    # dtype=str: read everything as text first, so nothing is changed before our own type conversion
    raw = pd.read_csv(path, dtype=str, usecols=keep, keep_default_na=False, na_values=[""])
    raw.columns = clean_column_names(raw.columns)
    for c in wanted_columns:            # a column Inside Airbnb dropped in this snapshot -> empty column
        if c not in raw.columns:
            raw[c] = pd.NA
    return raw[wanted_columns]


def save_table(con, schema, table, df):
    """Write a pandas table into the DuckDB database as <schema>.<table> (replaces an older version)."""
    con.register("incoming", df)
    con.execute(f"CREATE OR REPLACE TABLE {schema}.{table} AS SELECT * FROM incoming")
    con.unregister("incoming")


def split_and_save(con, table, raw, typed, reasons):
    """Valid rows -> silver.<table>, failed rows (raw values + reason) -> quarantine.<table>, in DuckDB."""
    ok = reasons.isna()
    silver = typed[ok].reset_index(drop=True)
    quarantine = raw[~ok].astype("string").assign(reject_reason=reasons[~ok].astype("string")).reset_index(drop=True)
    save_table(con, "silver", table, silver)
    save_table(con, "quarantine", table, quarantine)
    print(f"  saved in DuckDB: silver.{table} and quarantine.{table}")

    counts = {"table": table, "rows_in_bronze": len(raw), "valid_rows": int(ok.sum()),
              "invalid_rows": int((~ok).sum()), "rows_in_silver": len(silver), "rows_in_quarantine": len(quarantine)}
    counts["reconciles"] = counts["rows_in_bronze"] == counts["rows_in_silver"] + counts["rows_in_quarantine"]
    print(f"  {counts['rows_in_bronze']:,} in Bronze -> {counts['rows_in_silver']:,} in Silver "
          f"+ {counts['rows_in_quarantine']:,} in quarantine   reconciles: {counts['reconciles']}")
    reason_counts = reasons[~ok].value_counts().rename_axis("reject_reason").reset_index(name="rows")
    return silver, counts, reason_counts.assign(table=table)


# ---------- the three tables ----------
def build_neighbourhoods(container, con):
    path = read_from_bronze(container, "neighbourhoods.geojson")
    features = json.loads(path.read_text(encoding="utf-8"))["features"]
    hoods = pd.DataFrame([f["properties"] for f in features])[["neighbourhood", "neighbourhood_group"]]
    hoods = hoods.dropna().drop_duplicates().sort_values(["neighbourhood_group", "neighbourhood"])
    save_table(con, "silver", "neighbourhoods", hoods.reset_index(drop=True))
    print(f"  {len(hoods)} named neighbourhoods saved in DuckDB: silver.neighbourhoods")
    return set(hoods["neighbourhood"])


def build_listings(container, con, known_neighbourhoods):
    path = read_from_bronze(container, "listings.csv.gz")
    wanted = ["id", "last_scraped", "host_id", "host_is_superhost", "calculated_host_listings_count",
              "neighbourhood_cleansed", "neighbourhood_group_cleansed", "latitude", "longitude",
              "property_type", "room_type", "accommodates", "bedrooms", "beds", "bathrooms_text", "price",
              "minimum_nights", "maximum_nights", "has_availability", "availability_30", "availability_90",
              "availability_365", "number_of_reviews", "number_of_reviews_ltm", "first_review", "last_review",
              "review_scores_rating", "reviews_per_month", "instant_bookable", "license"]
    raw = read_csv_checked(path, "listings", wanted)

    t = pd.DataFrame(index=raw.index)
    t["listing_id"] = qc.to_number(raw["id"]).astype("Int64")
    t["last_scraped"] = qc.to_date(raw["last_scraped"])
    t["host_id"] = qc.to_number(raw["host_id"]).astype("Int64")
    t["is_superhost"] = raw["host_is_superhost"].eq("t").fillna(False)            # missing -> not a superhost
    t["host_listing_count"] = qc.to_number(raw["calculated_host_listings_count"]).astype("Int64")
    t["neighbourhood"] = raw["neighbourhood_cleansed"].str.strip()
    t["neighbourhood_group"] = raw["neighbourhood_group_cleansed"].str.strip()
    t["latitude"] = qc.to_number(raw["latitude"])
    t["longitude"] = qc.to_number(raw["longitude"])
    t["property_type"] = raw["property_type"]
    t["room_type"] = raw["room_type"].str.strip()
    t["accommodates"] = qc.to_number(raw["accommodates"]).astype("Int64")
    t["bedrooms"] = qc.to_number(raw["bedrooms"])
    t["beds"] = qc.to_number(raw["beds"])
    # bathrooms: the number is inside the text, e.g. "1.5 shared baths" -> 1.5, "Half-bath" -> 0.5
    bath_text = raw["bathrooms_text"].str.lower()
    t["bathrooms"] = qc.to_number(bath_text.str.extract(r"(\d+(?:\.\d+)?)")[0]).where(
        ~bath_text.str.contains("half", na=False), 0.5)
    t["shared_bath"] = bath_text.str.contains("shared", na=False)
    # price: "$1,234.00" -> 1234.0  (Inside Airbnb shows a $ sign, but Berlin prices are in EUR)
    t["price_eur"] = qc.to_number(raw["price"].str.replace(r"[$€,\s]", "", regex=True))
    t["has_price"] = t["price_eur"].notna()     # no price = not bookable right now; the row stays in Silver
    t["minimum_nights"] = qc.to_number(raw["minimum_nights"]).astype("Int64")
    t["maximum_nights"] = qc.to_number(raw["maximum_nights"]).astype("Int64")
    t["has_availability"] = raw["has_availability"].eq("t").fillna(False)
    for c in ["availability_30", "availability_90", "availability_365"]:
        t[c] = qc.to_number(raw[c]).astype("Int64")
    t["number_of_reviews"] = qc.to_number(raw["number_of_reviews"]).fillna(0).astype("Int64")   # missing -> 0
    t["reviews_last_12m"] = qc.to_number(raw["number_of_reviews_ltm"]).fillna(0).astype("Int64")
    t["first_review"] = qc.to_date(raw["first_review"])
    t["last_review"] = qc.to_date(raw["last_review"])
    t["review_scores_rating"] = qc.to_number(raw["review_scores_rating"])   # empty = no reviews yet (kept empty)
    t["reviews_per_month"] = qc.to_number(raw["reviews_per_month"]).fillna(0)
    t["instant_bookable"] = raw["instant_bookable"].eq("t").fillna(False)
    licence = raw["license"].fillna("").str.strip()
    t["license_status"] = "Number shown"
    t.loc[licence.eq(""), "license_status"] = "No number shown"
    t.loc[licence.str.lower().str.contains("exempt"), "license_status"] = "Says exempt"
    t["snapshot_date"] = SNAPSHOT

    reasons = qc.first_failed_rule(qc.listing_rules(raw, t, known_neighbourhoods), raw.index)
    return split_and_save(con, "listings", raw, t, reasons)


def build_calendar(container, con, silver_listing_ids):
    path = read_from_bronze(container, "calendar.csv.gz")
    raw = read_csv_checked(path, "calendar", ["listing_id", "date", "available", "minimum_nights", "maximum_nights"])
    t = pd.DataFrame(index=raw.index)
    t["listing_id"] = qc.to_number(raw["listing_id"]).astype("Int64")
    t["date"] = qc.to_date(raw["date"])
    t["is_available"] = raw["available"].eq("t")
    t["minimum_nights"] = qc.to_number(raw["minimum_nights"]).astype("Int64")
    t["maximum_nights"] = qc.to_number(raw["maximum_nights"]).astype("Int64")
    reasons = qc.first_failed_rule(qc.calendar_rules(raw, t, silver_listing_ids), raw.index)
    return split_and_save(con, "calendar", raw, t, reasons)


def build_reviews(container, con, silver_listing_ids):
    path = read_from_bronze(container, "reviews.csv.gz")
    raw = read_csv_checked(path, "reviews", ["id", "listing_id", "date"])   # no names, no review texts
    t = pd.DataFrame(index=raw.index)
    t["review_id"] = qc.to_number(raw["id"]).astype("Int64")
    t["listing_id"] = qc.to_number(raw["listing_id"]).astype("Int64")
    t["review_date"] = qc.to_date(raw["date"])
    reasons = qc.first_failed_rule(qc.review_rules(raw, t, silver_listing_ids, SNAPSHOT), raw.index)
    return split_and_save(con, "reviews", raw, t, reasons)


def main():
    print("Connecting to Azure (Bronze) ...")
    container = az.get_container()
    print(f"Opening the DuckDB database: {settings.DUCKDB_FILE.relative_to(settings.PROJECT_ROOT)}")
    con = duckdb.connect(str(settings.DUCKDB_FILE))
    for schema in ("silver", "quarantine", "audit"):
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

    print("\nneighbourhoods")
    known_neighbourhoods = build_neighbourhoods(container, con)
    print("\nlistings")
    listings, c1, r1 = build_listings(container, con, known_neighbourhoods)
    silver_ids = set(listings["listing_id"].dropna().astype(int))
    print("\ncalendar")
    _, c2, r2 = build_calendar(container, con, silver_ids)
    print("\nreviews")
    _, c3, r3 = build_reviews(container, con, silver_ids)

    recon = pd.DataFrame([c1, c2, c3])
    quality = pd.concat([r1, r2, r3])[["table", "reject_reason", "rows"]].reset_index(drop=True)
    save_table(con, "audit", "reconciliation_silver", recon)       # in the database ...
    save_table(con, "audit", "quality_report_silver", quality)
    recon.to_csv(settings.LOG_DIR / "reconciliation_silver.csv", index=False)   # ... and as CSV in logs/
    quality.to_csv(settings.LOG_DIR / "quality_report_silver.csv", index=False)

    print("\n================ RECONCILIATION ================")
    print(recon.to_string(index=False))
    print("\n================ WHY ROWS WENT TO QUARANTINE ================")
    print(quality.to_string(index=False) if len(quality) else "no rows failed")
    print("\n================ TABLES IN THE DUCKDB DATABASE ================")
    print(con.sql("SELECT schema_name, table_name, estimated_size AS approx_rows FROM duckdb_tables() "
                  "WHERE schema_name IN ('silver', 'quarantine', 'audit') ORDER BY 1, 2").df().to_string(index=False))
    con.close()
    print("\nPHASE 3 DONE: SILVER IS READY (in DuckDB)" if recon["reconciles"].all() else "\nPROBLEM: reconciliation failed")


if __name__ == "__main__":
    main()
