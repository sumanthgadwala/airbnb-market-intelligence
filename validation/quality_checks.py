"""
quality_checks.py - the data quality rules for the Silver layer.

Every rule answers one question per row: "does this row FAIL the rule?" (True = fails).
A row that fails is NOT deleted: it goes to the quarantine table together with the name of the
FIRST rule it failed (the "rejection reason"). Rows that pass every rule go to Silver.
"""
import pandas as pd

# ---------- Settings for the rules ----------
PRICE_MIN, PRICE_MAX = 10, 2000             # a valid nightly price in EUR
BERLIN_LAT = (52.30, 52.70)                 # Berlin lies inside this box
BERLIN_LON = (13.05, 13.80)
ROOM_TYPES = {"Entire home/apt", "Private room", "Shared room", "Hotel room"}
FIRST_REVIEW_DATE = pd.Timestamp("2008-01-01")   # Airbnb did not exist before 2008

# Columns that must exist in each Bronze file, otherwise the pipeline stops
REQUIRED_COLUMNS = {
    "listings": {"id", "last_scraped", "host_id", "neighbourhood_cleansed", "neighbourhood_group_cleansed",
                 "latitude", "longitude", "room_type", "price", "minimum_nights", "availability_365",
                 "number_of_reviews", "first_review", "last_review", "review_scores_rating"},
    "calendar": {"listing_id", "date", "available"},
    "reviews": {"listing_id", "id", "date"},
}


# ---------- Small helpers used by the rules and the cleaning step ----------
def check_required_columns(columns, table):
    """Stop with a clear message if a required column is missing."""
    missing = REQUIRED_COLUMNS[table] - set(columns)
    if missing:
        raise ValueError(f"{table}: required columns are missing: {sorted(missing)}")
    print(f"  required columns present: {len(REQUIRED_COLUMNS[table])} of {len(REQUIRED_COLUMNS[table])}")


def to_number(series):
    """Text -> number. Text that is not a number becomes empty (NaN)."""
    return pd.to_numeric(series, errors="coerce")


def to_date(series):
    """Text 'YYYY-MM-DD' -> date. Text in any other format becomes empty (NaT)."""
    return pd.to_datetime(series, format="%Y-%m-%d", errors="coerce")


def bad_date(raw, parsed):
    """True where a date was given but could not be read (empty dates are allowed)."""
    return raw.notna() & parsed.isna()


def first_failed_rule(rules, index):
    """Go through the rules in order and remember, for each row, the first rule it failed."""
    reason = pd.Series(pd.NA, index=index, dtype="object")
    for rule_name, failed in rules.items():
        failed = failed.fillna(False).astype(bool)
        reason = reason.mask(reason.isna() & failed, rule_name)
    return reason


# ---------- Rules per table (order matters: the first failed rule is the reason) ----------
def listing_rules(raw, typed, known_neighbourhoods):
    price_given = raw["price"].notna()
    return {
        "missing_listing_id": typed["listing_id"].isna(),
        "exact_duplicate": raw.duplicated(keep="first"),
        "duplicate_listing_id": typed["listing_id"].notna() & typed["listing_id"].duplicated(keep="first"),
        "invalid_price": price_given & ~typed["price_eur"].between(PRICE_MIN, PRICE_MAX),
        "coordinates_outside_berlin": ~(typed["latitude"].between(*BERLIN_LAT) & typed["longitude"].between(*BERLIN_LON)),
        "unknown_room_type": ~typed["room_type"].isin(ROOM_TYPES),
        "unknown_neighbourhood": ~typed["neighbourhood"].isin(known_neighbourhoods),
        "bad_date_format": (bad_date(raw["last_scraped"], typed["last_scraped"])
                            | bad_date(raw["first_review"], typed["first_review"])
                            | bad_date(raw["last_review"], typed["last_review"])),
    }


def calendar_rules(raw, typed, silver_listing_ids):
    return {
        "missing_listing_id": typed["listing_id"].isna(),
        "exact_duplicate": raw.duplicated(keep="first"),
        "listing_not_in_silver": ~typed["listing_id"].isin(silver_listing_ids),
        "bad_date_format": typed["date"].isna(),
        "invalid_availability": ~raw["available"].isin(["t", "f"]),
        "duplicate_listing_date": typed.duplicated(subset=["listing_id", "date"], keep="first"),
    }


def review_rules(raw, typed, silver_listing_ids, snapshot_date):
    return {
        "missing_id": typed["review_id"].isna() | typed["listing_id"].isna(),
        "exact_duplicate": raw.duplicated(keep="first"),
        "duplicate_review_id": typed["review_id"].notna() & typed["review_id"].duplicated(keep="first"),
        "listing_not_in_silver": ~typed["listing_id"].isin(silver_listing_ids),
        "bad_date": (typed["review_date"].isna()
                     | (typed["review_date"] > snapshot_date)
                     | (typed["review_date"] < FIRST_REVIEW_DATE)),
    }
