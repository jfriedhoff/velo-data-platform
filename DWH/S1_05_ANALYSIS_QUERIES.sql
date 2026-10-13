-- =====================================================================
-- Analysis queries S1 on the Velo data warehouse (Spark SQL)
-- Purpose: answer the S1 analysis questions of analyse.md, using only
-- the star schema (fact_ride and its dimensions), never the source.
-- Run with Spark on the Delta tables in spark-warehouse, registered as
-- views with their table name: fact_ride, dim_date, dim_weather, dim_lock.
-- Each query states the result found on the test data.
-- "Valid ride" = duration_minutes > 0, as in analyse.md 1.1.
-- Distance analyses additionally require distance_km > 0.
-- =====================================================================


-- =====================================================================
-- 1. Hebben datumparameters (dag, week, maand) invloed op de afgelegde
--    afstand?
-- =====================================================================

-- 1a. Average distance per day of the week.
-- Found: hardly any influence: 2.690 km (Friday) to 2.739 km (Tuesday).
SELECT d.day_of_week_start_monday,
       d.calendar_day,
       COUNT(*)                     AS rides,
       ROUND(AVG(f.distance_km), 3) AS avg_distance_km
FROM fact_ride f
JOIN dim_date d ON f.date_SK = d.date_SK
WHERE f.duration_minutes > 0
  AND f.distance_km > 0
GROUP BY d.day_of_week_start_monday, d.calendar_day
ORDER BY d.day_of_week_start_monday;

-- 1b. Average distance per week of the year.
-- Found: hardly any influence: 2.681 km (week 53) to 2.766 km (week 39).
SELECT d.week_of_year_iso,
       COUNT(*)                     AS rides,
       ROUND(AVG(f.distance_km), 3) AS avg_distance_km
FROM fact_ride f
JOIN dim_date d ON f.date_SK = d.date_SK
WHERE f.duration_minutes > 0
  AND f.distance_km > 0
GROUP BY d.week_of_year_iso
ORDER BY d.week_of_year_iso;

-- 1c. Average distance per month of the year.
-- Found: hardly any influence: 2.709 km (December) to 2.746 km (September).
SELECT d.month_of_year,
       d.calendar_month,
       COUNT(*)                     AS rides,
       ROUND(AVG(f.distance_km), 3) AS avg_distance_km
FROM fact_ride f
JOIN dim_date d ON f.date_SK = d.date_SK
WHERE f.duration_minutes > 0
  AND f.distance_km > 0
GROUP BY d.month_of_year, d.calendar_month
ORDER BY d.month_of_year;


-- =====================================================================
-- 2. Heeft het weer invloed op de duur van ritten; worden er langere
--    ritten gedaan bij aangenaam weer?
-- =====================================================================

-- 2a. Average duration per weather type.
-- Onbekend (no weather response for that hour and zipcode) is shown for
-- reference only: it holds almost all rides, including Step and Scooter.
-- Found: Aangenaam 12.24 min (1,142 rides), Neutraal 12.22 (1,026),
--        Onaangenaam 11.75 (971), Onbekend 10.61 (3,720,522).
--        Slightly longer rides without precipitation, on few rides.
SELECT w.weather_type,
       COUNT(*)                          AS rides,
       ROUND(AVG(f.duration_minutes), 2) AS avg_duration_minutes
FROM fact_ride f
JOIN dim_weather w ON f.weather_SK = w.weather_SK
WHERE f.duration_minutes > 0
GROUP BY w.weather_type
ORDER BY avg_duration_minutes DESC;


-- =====================================================================
-- 3. Welke zipcodes hebben de meeste ritten?
-- =====================================================================

-- 3a. Rides per zipcode of the start station.
-- Rides without a start lock (Step, Scooter) have no zipcode and do not count.
-- Found: 2000 (950,748), 2018 (646,231), 2060 (361,098), ...,
--        2020 has the fewest rides (61,512).
SELECT l.zipcode,
       l.district,
       COUNT(*) AS rides
FROM fact_ride f
JOIN dim_lock l ON f.start_lock_SK = l.lock_SK
WHERE f.duration_minutes > 0
  AND f.start_lock_SK <> -1
GROUP BY l.zipcode, l.district
ORDER BY rides DESC;


-- =====================================================================
-- 4. Welke sloten worden het meest gebruikt in de afgelopen maand?
-- =====================================================================

-- "Afgelopen maand" = the month up to the reference date (analyse.md 1.1).
-- The test data ends on 2023-09-15, so that date is the reference date;
-- on live data use CURRENT_DATE.
DECLARE OR REPLACE VARIABLE reference_date DATE DEFAULT DATE '2023-09-15';

-- 4a. The 10 most used locks of the last month.
-- A lock wears when a vehicle is taken and when it is returned,
-- so a ride counts for its start lock and for its end lock.
-- Found: lock 18 of station 001 (Koningin Astridplein) is used most:
--        720 times; the 10th lock 681 times.
WITH lock_use AS (
    SELECT date_SK, start_lock_SK AS lock_SK
    FROM fact_ride
    WHERE duration_minutes > 0
    UNION ALL
    SELECT date_SK, end_lock_SK AS lock_SK
    FROM fact_ride
    WHERE duration_minutes > 0
)
SELECT l.station_nr,
       l.station_lock_nr,
       l.street,
       l.house_number,
       l.zipcode,
       COUNT(*) AS times_used
FROM lock_use u
JOIN dim_date d ON u.date_SK = d.date_SK
JOIN dim_lock l ON u.lock_SK = l.lock_SK
WHERE u.lock_SK <> -1
  AND d.calendar_date >= ADD_MONTHS(reference_date, -1)
  AND d.calendar_date <= reference_date
GROUP BY l.station_nr, l.station_lock_nr, l.street, l.house_number, l.zipcode
ORDER BY times_used DESC
LIMIT 10;


-- =====================================================================
-- 5. Eigen vraag: welke stations hebben het grootste verschil tussen het
--    aantal vertrekkende en aankomende ritten?
-- =====================================================================

-- 5a. The 10 stations with the largest difference.
-- Only rides with a start and an end lock (analyse.md 2.3 "Eigen vraag S1").
-- Positive difference: more rides leave than arrive (the station runs empty).
-- Found: station 019 (+209) and 026 Meir (+206) differ most, on about
--        15,000 and 10,000 departures: the stations are well balanced.
WITH station_rides AS (
    SELECT l.station_nr, l.street, 1 AS departure, 0 AS arrival
    FROM fact_ride f
    JOIN dim_lock l ON f.start_lock_SK = l.lock_SK
    WHERE f.duration_minutes > 0
      AND f.start_lock_SK <> -1
      AND f.end_lock_SK <> -1
    UNION ALL
    SELECT l.station_nr, l.street, 0 AS departure, 1 AS arrival
    FROM fact_ride f
    JOIN dim_lock l ON f.end_lock_SK = l.lock_SK
    WHERE f.duration_minutes > 0
      AND f.start_lock_SK <> -1
      AND f.end_lock_SK <> -1
)
SELECT station_nr,
       street,
       SUM(departure)                AS departures,
       SUM(arrival)                  AS arrivals,
       SUM(departure) - SUM(arrival) AS difference
FROM station_rides
GROUP BY station_nr, street
ORDER BY ABS(difference) DESC
LIMIT 10;
