-- gold_transformations.sql
-- DuckDB SQL that turns the Silver tables into business-ready Gold tables (a star schema + KPI tables).
-- Star schema: Fact_Listings, Fact_Calendar and Fact_Reviews share Dim_Neighbourhood and Dim_Room_Type;
-- Fact_Calendar and Fact_Reviews also share Dim_Date.
-- transformation/gold.py first makes the Silver tables in DuckDB available as views:
--   silver_listings, silver_calendar, silver_reviews, silver_neighbourhoods
--
-- Honest wording used everywhere:
--   * "listed price" = the price shown on Airbnb, NOT money actually earned
--   * "marked available" = the calendar day is open; a closed day can be booked OR blocked by the host,
--     so availability is NOT the same as occupancy

-- ===================== DIMENSIONS =====================

-- Dim_Neighbourhood: one row per neighbourhood, with its borough (Bezirk)
CREATE OR REPLACE TABLE dim_neighbourhood AS
SELECT
    row_number() OVER (ORDER BY neighbourhood_group, neighbourhood) AS neighbourhood_key,
    neighbourhood,
    neighbourhood_group AS borough
FROM silver_neighbourhoods;

-- Dim_Room_Type: one row per room type, with a plain-English description
CREATE OR REPLACE TABLE dim_room_type AS
SELECT
    row_number() OVER (ORDER BY room_type) AS room_type_key,
    room_type,
    CASE room_type
        WHEN 'Entire home/apt' THEN 'Whole flat or house'
        WHEN 'Private room'    THEN 'Private room in a shared home'
        WHEN 'Shared room'     THEN 'Shared room'
        WHEN 'Hotel room'      THEN 'Hotel room'
    END AS room_type_description
FROM (SELECT DISTINCT room_type FROM silver_listings);

-- Dim_Date: one row per day, covering every review date and every calendar date
CREATE OR REPLACE TABLE dim_date AS
WITH bounds AS (
    SELECT
        CAST(least((SELECT min(review_date) FROM silver_reviews), (SELECT min(date) FROM silver_calendar)) AS DATE) AS first_day,
        CAST(greatest((SELECT max(review_date) FROM silver_reviews), (SELECT max(date) FROM silver_calendar)) AS DATE) AS last_day
),
days AS (
    SELECT CAST(unnest(generate_series(first_day, last_day, INTERVAL 1 DAY)) AS DATE) AS date FROM bounds
)
SELECT
    CAST(strftime(date, '%Y%m%d') AS INTEGER)       AS date_key,
    date,
    year(date)                                      AS year,
    quarter(date)                                   AS quarter,
    month(date)                                     AS month_number,
    strftime(date, '%b')                            AS month_name,
    CAST(date_trunc('month', date) AS DATE)         AS month_start,
    strftime(date, '%Y-%m')                         AS year_month,
    isodow(date)                                    AS day_of_week_number,
    strftime(date, '%a')                            AS day_name,
    isodow(date) IN (6, 7)                          AS is_weekend,
    -- reviews are only complete for months that ended before the snapshot date
    date_trunc('month', date) < date_trunc('month', (SELECT max(snapshot_date) FROM silver_listings)) AS is_complete_review_month
FROM days
ORDER BY date;

-- ===================== FACTS =====================

-- Fact_Listings: one row per listing (the grain of the market)
CREATE OR REPLACE TABLE fact_listings AS
SELECT
    l.listing_id,
    n.neighbourhood_key,
    r.room_type_key,
    l.host_id,
    l.is_superhost,
    CASE WHEN l.host_listing_count > 1 THEN 'Multi-listing host' ELSE 'Single-listing host' END AS host_type,
    l.latitude,
    l.longitude,
    l.property_type,
    l.accommodates,
    l.bedrooms,
    l.beds,
    l.bathrooms,
    l.shared_bath,
    l.price_eur AS listed_price_eur,
    l.has_price,
    CASE
        WHEN NOT l.has_price      THEN 'No price shown'
        WHEN l.price_eur < 50     THEN 'EUR 10-49'
        WHEN l.price_eur < 100    THEN 'EUR 50-99'
        WHEN l.price_eur < 150    THEN 'EUR 100-149'
        WHEN l.price_eur < 200    THEN 'EUR 150-199'
        WHEN l.price_eur < 300    THEN 'EUR 200-299'
        ELSE 'EUR 300+'
    END AS price_band,
    CASE
        WHEN NOT l.has_price      THEN 7
        WHEN l.price_eur < 50     THEN 1
        WHEN l.price_eur < 100    THEN 2
        WHEN l.price_eur < 150    THEN 3
        WHEN l.price_eur < 200    THEN 4
        WHEN l.price_eur < 300    THEN 5
        ELSE 6
    END AS price_band_order,
    l.minimum_nights,
    CASE WHEN l.minimum_nights >= 30 THEN 'Long stay (30+ nights)' ELSE 'Short stay (under 30 nights)' END AS stay_type,
    l.availability_30,
    l.availability_90,
    l.availability_365,
    l.number_of_reviews,
    l.reviews_last_12m,
    l.review_scores_rating,
    l.reviews_per_month,
    l.first_review,
    l.last_review,
    l.instant_bookable,
    l.license_status,
    l.snapshot_date
FROM silver_listings AS l
JOIN dim_neighbourhood AS n ON n.neighbourhood = l.neighbourhood
JOIN dim_room_type     AS r ON r.room_type     = l.room_type;

-- Fact_Calendar: one row per listing per calendar day (about 13 months ahead of the snapshot)
-- Connected directly to Dim_Date, Dim_Neighbourhood and Dim_Room_Type (star schema)
CREATE OR REPLACE TABLE fact_calendar AS
SELECT
    c.listing_id,
    CAST(strftime(c.date, '%Y%m%d') AS INTEGER) AS date_key,
    c.is_available,
    CAST(c.is_available AS INTEGER) AS available_flag,   -- 1 = marked available, 0 = not available
    f.neighbourhood_key,
    f.room_type_key
FROM silver_calendar AS c
JOIN fact_listings AS f ON f.listing_id = c.listing_id;

-- Fact_Reviews: one row per guest review (no names, no texts), connected to the same dimensions
CREATE OR REPLACE TABLE fact_reviews AS
SELECT
    r.review_id,
    r.listing_id,
    CAST(strftime(r.review_date, '%Y%m%d') AS INTEGER) AS date_key,
    f.neighbourhood_key,
    f.room_type_key
FROM silver_reviews AS r
JOIN fact_listings AS f ON f.listing_id = r.listing_id;

-- ===================== KPI TABLES =====================

-- Market_KPIs: the key numbers for Berlin, each borough, each neighbourhood and each room type
CREATE OR REPLACE TABLE market_kpis AS
WITH listing_base AS (
    SELECT f.*, n.neighbourhood, n.borough, r.room_type
    FROM fact_listings AS f
    JOIN dim_neighbourhood AS n USING (neighbourhood_key)
    JOIN dim_room_type     AS r USING (room_type_key)
),
calendar_share AS (
    SELECT listing_id, avg(available_flag) AS share_days_available
    FROM fact_calendar
    GROUP BY listing_id
)
SELECT
    CASE
        WHEN GROUPING(room_type) = 0     THEN 'Room type'
        WHEN GROUPING(neighbourhood) = 0 THEN 'Neighbourhood'
        WHEN GROUPING(borough) = 0       THEN 'Borough'
        ELSE 'City'
    END AS level,
    CASE
        WHEN GROUPING(room_type) = 0     THEN 4
        WHEN GROUPING(neighbourhood) = 0 THEN 3
        WHEN GROUPING(borough) = 0       THEN 2
        ELSE 1
    END AS level_order,
    CASE
        WHEN GROUPING(room_type) = 0     THEN room_type
        WHEN GROUPING(neighbourhood) = 0 THEN neighbourhood
        WHEN GROUPING(borough) = 0       THEN borough
        ELSE 'Berlin'
    END AS name,
    CASE WHEN GROUPING(neighbourhood) = 0 THEN borough END AS borough,
    count(*)                                                        AS total_listings,
    count(*) FILTER (WHERE b.has_price)                             AS listings_with_price,
    round(avg(b.listed_price_eur) FILTER (WHERE b.has_price), 2)    AS avg_listed_price_eur,
    median(b.listed_price_eur) FILTER (WHERE b.has_price)           AS median_listed_price_eur,
    round(avg(b.number_of_reviews), 2)                              AS avg_reviews_per_listing,
    round(avg(b.review_scores_rating), 2)                           AS avg_rating,
    round(avg(c.share_days_available), 4)                           AS avg_share_calendar_days_available
FROM listing_base AS b
LEFT JOIN calendar_share AS c USING (listing_id)
GROUP BY GROUPING SETS ((), (borough), (borough, neighbourhood), (room_type))
ORDER BY level_order, total_listings DESC;

-- Availability trend: share of listing-days marked available, per month
CREATE OR REPLACE TABLE availability_by_month AS
SELECT
    d.month_start                                          AS month,
    count(*)                                               AS listing_days,
    sum(c.available_flag)                                  AS days_marked_available,
    round(avg(c.available_flag), 4)                        AS share_marked_available,
    count(DISTINCT d.date)                                 AS days_in_data,
    count(DISTINCT d.date) = day(last_day(min(d.date)))    AS is_full_month
FROM fact_calendar AS c
JOIN dim_date AS d USING (date_key)
GROUP BY 1
ORDER BY 1;

-- Review trend: reviews written per month (a rough signal of demand over time)
CREATE OR REPLACE TABLE reviews_by_month AS
WITH monthly AS (
    SELECT CAST(date_trunc('month', review_date) AS DATE) AS month, count(*) AS reviews
    FROM silver_reviews
    GROUP BY 1
)
SELECT
    month,
    reviews,
    month < (SELECT CAST(date_trunc('month', max(snapshot_date)) AS DATE) FROM silver_listings) AS is_full_month
FROM monthly
ORDER BY month;