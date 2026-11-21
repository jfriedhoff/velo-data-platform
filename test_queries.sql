-- =====================================================================
-- Validation queries on the operational Velo database (PostgreSQL)
-- Purpose: verify every assumption in analysis.md against the source.
-- Each query states the result found on the test data.
-- Run against database "velo", schema "public".
-- "Valid ride" = duration > 0 (endtime > starttime), as in analysis.md.
-- Rides with a duration <= 0 were deleted from the source on the client's request
-- (see the cleanup at the end of this file); the results below are after that cleanup.
-- Distance and speed analyses additionally require start point <> end point.
-- =====================================================================


-- =====================================================================
-- 1. Structure: tables, columns and types
-- =====================================================================

-- 1a. All columns used in the source analysis exist.
-- Found: 48 columns; every mapped column present.
--        Points are type point, both zipcodes are varchar.
SELECT table_name, column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'public'
  AND table_name IN ('rides', 'subscriptions', 'velo_users', 'vehicles',
                     'bikelots', 'bike_types', 'locks', 'stations')
ORDER BY table_name, ordinal_position;

-- 1b. vehicles has no city column ("Eén stad").
-- Found: 0 rows.
SELECT column_name
FROM information_schema.columns
WHERE table_name = 'vehicles' AND column_name ILIKE '%city%';

-- 1c. stations.cityid cannot be used to filter on one city either.
-- Found: 1 row, cityid NULL for all 301 stations.
SELECT cityid, COUNT(*) AS stations
FROM stations
GROUP BY cityid;

-- 1d. No weather table in the database (weather source is external).
-- Found: 0 rows.
SELECT table_name
FROM information_schema.tables
WHERE table_name ILIKE '%weather%' OR table_name ILIKE '%weer%';

-- 1e. Vehicle types.
-- Found: 1 Velo Bike, 2 Velo E-Bike, 3 Step, 4 Scooter.
SELECT * FROM bike_types ORDER BY biketypeid;


-- =====================================================================
-- 2. Customer rides vs service rides
-- =====================================================================

-- 2a. Service rides have no subscription and are not loaded.
-- Found: 3,856,989 rides: 133,328 service rides, 3,723,661 customer rides.
SELECT COUNT(*)                                          AS total_rides,
       COUNT(*) FILTER (WHERE subscriptionid IS NULL)     AS service_rides,
       COUNT(*) FILTER (WHERE subscriptionid IS NOT NULL) AS customer_rides
FROM rides;


-- =====================================================================
-- 3. Referential integrity: are the INNER joins safe?
-- Every query should return 0; otherwise an INNER join loses rides.
-- =====================================================================

-- 3a. Ride with a non-existing subscription.
SELECT COUNT(*) AS rides_invalid_subscription
FROM rides r
LEFT JOIN subscriptions s ON r.subscriptionid = s.subscriptionid
WHERE r.subscriptionid IS NOT NULL AND s.subscriptionid IS NULL;

-- 3b. Subscription without a user.
SELECT COUNT(*) AS subscriptions_without_user
FROM subscriptions s
LEFT JOIN velo_users u ON s.userid = u.userid
WHERE u.userid IS NULL;

-- 3c. Ride whose vehicle type cannot be found.
SELECT COUNT(*) AS rides_without_vehicle_type
FROM rides r
LEFT JOIN vehicles v    ON r.vehicleid = v.vehicleid
LEFT JOIN bikelots bl   ON v.bikelotid = bl.bikelotid
LEFT JOIN bike_types bt ON bl.biketypeid = bt.biketypeid
WHERE bt.biketypeid IS NULL;

-- 3d. Lock without a station.
SELECT COUNT(*) AS locks_without_station
FROM locks l
LEFT JOIN stations s ON l.stationid = s.stationid
WHERE s.stationid IS NULL;

-- 3e. Ride referring to a non-existing lock.
SELECT COUNT(*) FILTER (WHERE r.startlockid IS NOT NULL AND ls.lockid IS NULL) AS unknown_start_lock,
       COUNT(*) FILTER (WHERE r.endlockid   IS NOT NULL AND le.lockid IS NULL) AS unknown_end_lock
FROM rides r
LEFT JOIN locks ls ON r.startlockid = ls.lockid
LEFT JOIN locks le ON r.endlockid   = le.lockid;

-- 3f. customer_id is unique in the source.
-- Found: 0 rows.
SELECT userid, COUNT(*)
FROM velo_users
GROUP BY userid
HAVING COUNT(*) > 1;


-- =====================================================================
-- 4. Locks per vehicle type (-1 "Geen slot")
-- =====================================================================

-- 4a. Customer rides: which types have locks?
-- Found: Step/Scooter never a start or end lock;
--        bikes always both (0 without end lock).
SELECT bt.biketypeid,
       bt.biketypedescription,
       COUNT(*)                                      AS rides,
       COUNT(*) FILTER (WHERE r.startlockid IS NULL) AS no_start_lock,
       COUNT(*) FILTER (WHERE r.endlockid   IS NULL) AS no_end_lock
FROM rides r
JOIN vehicles v    ON r.vehicleid = v.vehicleid
JOIN bikelots bl   ON v.bikelotid = bl.bikelotid
JOIN bike_types bt ON bl.biketypeid = bt.biketypeid
WHERE r.subscriptionid IS NOT NULL
GROUP BY bt.biketypeid, bt.biketypedescription
ORDER BY bt.biketypeid;

-- 4b. The 2,960 bike rides without end lock are all service rides.
-- Found: service_ride = true, 2,960.
SELECT r.subscriptionid IS NULL AS service_ride,
       COUNT(*)                 AS bike_rides_without_end_lock
FROM rides r
JOIN vehicles v  ON r.vehicleid = v.vehicleid
JOIN bikelots bl ON v.bikelotid = bl.bikelotid
WHERE bl.biketypeid IN (1, 2)
  AND r.endlockid IS NULL
GROUP BY 1;


-- =====================================================================
-- 5. Time: period, open rides, negative durations
-- =====================================================================

-- 5a. Overall period and anomalies (customer rides).
-- Found: 2019-09-21 to 2023-09-15; 0 without end time; 0 negative.
--        Before the cleanup: from 2015-09-22, with 13 negative.
SELECT MIN(starttime)                              AS first_ride,
       MAX(starttime)                              AS last_ride,
       COUNT(*) FILTER (WHERE endtime IS NULL)     AS no_end_time,
       COUNT(*) FILTER (WHERE endtime < starttime) AS negative_duration
FROM rides
WHERE subscriptionid IS NOT NULL;

-- 5b. Rides per year: real data starts in 2019.
-- Found: first year 2019; every customer ride is valid.
--        Before the cleanup: 2015 had 13 rides, none valid; no rides 2016-2018.
SELECT EXTRACT(YEAR FROM starttime) AS year,
       COUNT(*)                     AS customer_rides,
       COUNT(*) FILTER (WHERE endtime > starttime) AS valid_rides
FROM rides
WHERE subscriptionid IS NOT NULL
GROUP BY 1
ORDER BY 1;

-- 5c. The 2015 rides are exactly the negative-duration rides.
-- Found: 0, 0 (before the cleanup: 13, 13; deleted with the cleanup).
SELECT COUNT(*)                                    AS rides_2015,
       COUNT(*) FILTER (WHERE endtime < starttime) AS of_which_negative
FROM rides
WHERE subscriptionid IS NOT NULL
  AND EXTRACT(YEAR FROM starttime) = 2015;

-- 5d. First valid day (start of the period for "rides per day").
-- Found: 2019-09-21.
SELECT MIN(starttime)::date AS first_valid_day
FROM rides
WHERE subscriptionid IS NOT NULL
  AND endtime > starttime;


-- =====================================================================
-- 6. Coordinates for the haversine distance
-- =====================================================================

-- 6a. Coordinate order in point.
-- Found: (latitude, longitude), e.g. (51.2, 4.4), same in both tables.
SELECT startpoint, endpoint FROM rides LIMIT 5;
SELECT gpscoord FROM stations LIMIT 5;

-- 6b. Missing points and same start/end point (customer rides).
-- Found: no NULL points; 6 same-point rides (5 step, 1 scooter), all with duration > 0.
--        Before the cleanup: 199,954 (153,321 bike, 46,616 e-bike, 13 step, 4 scooter).
-- Note: ~= is the equality operator for the point type.
SELECT bl.biketypeid,
       COUNT(*) FILTER (WHERE r.startpoint IS NULL)       AS no_start_point,
       COUNT(*) FILTER (WHERE r.endpoint   IS NULL)       AS no_end_point,
       COUNT(*) FILTER (WHERE r.startpoint ~= r.endpoint) AS same_point
FROM rides r
JOIN vehicles v  ON r.vehicleid = v.vehicleid
JOIN bikelots bl ON v.bikelotid = bl.bikelotid
WHERE r.subscriptionid IS NOT NULL
GROUP BY bl.biketypeid
ORDER BY bl.biketypeid;

-- 6c. Same-station bike rides are not real round trips.
-- Found: 0 rides: they all had a duration <= 0 and were deleted with the cleanup.
--        Before the cleanup: 199,937 rides, longest duration 0 s, none > 30 min.
SELECT COUNT(*)                                                               AS same_station,
       COUNT(*) FILTER (WHERE r.endtime - r.starttime > INTERVAL '30 minutes') AS longer_than_30_min,
       MIN(r.endtime - r.starttime)                                           AS shortest,
       MAX(r.endtime - r.starttime)                                           AS longest
FROM rides r
JOIN locks ls ON r.startlockid = ls.lockid
JOIN locks le ON r.endlockid   = le.lockid
WHERE r.subscriptionid IS NOT NULL
  AND ls.stationid = le.stationid;


-- =====================================================================
-- 7. Stations
-- =====================================================================

-- 7a. Each zipcode has exactly one district (label "2100 – Deurne").
-- Found: 0 rows.
SELECT zipcode,
       COUNT(DISTINCT district)           AS districts,
       STRING_AGG(DISTINCT district, ', ') AS district_names
FROM stations
GROUP BY zipcode
HAVING COUNT(DISTINCT district) > 1;

-- 7b. No missing station data (zipcode, district, coordinates).
-- Found: 301 stations, 0 missing.
SELECT COUNT(*)                                 AS stations,
       COUNT(*) FILTER (WHERE zipcode  IS NULL) AS no_zipcode,
       COUNT(*) FILTER (WHERE district IS NULL) AS no_district,
       COUNT(*) FILTER (WHERE gpscoord IS NULL) AS no_gpscoord
FROM stations;


-- =====================================================================
-- 8. Customers and the Velo area
-- =====================================================================

-- 8a. Countries and missing address data.
-- Found: 60,000 customers, all BE, none without zipcode or city.
SELECT country_code,
       COUNT(*)                                AS customers,
       COUNT(*) FILTER (WHERE zipcode IS NULL) AS no_zipcode,
       COUNT(*) FILTER (WHERE city    IS NULL) AS no_city
FROM velo_users
GROUP BY country_code
ORDER BY customers DESC;

-- 8b. Customers inside and outside the Velo area.
-- Found: both groups > 0.
SELECT (u.country_code = 'BE'
        AND u.zipcode IN (SELECT DISTINCT zipcode FROM stations)) AS in_velo_area,
       COUNT(*) AS customers
FROM velo_users u
GROUP BY 1;


-- =====================================================================
-- 9. Can the analysis questions be answered with the test data?
-- =====================================================================

-- 9a. Most used locks in the last month (reference = last ride).
-- Start and end locks both count (wear on take-out and return); valid rides only.
-- Found: non-empty top 10.
WITH ref AS (
    SELECT MAX(starttime)::date AS ref_date
    FROM rides
    WHERE subscriptionid IS NOT NULL
),
usage AS (
    SELECT r.startlockid AS lockid
    FROM rides r, ref
    WHERE r.subscriptionid IS NOT NULL AND r.startlockid IS NOT NULL
      AND r.endtime > r.starttime
      AND r.starttime::date >= ref.ref_date - INTERVAL '1 month'
    UNION ALL
    SELECT r.endlockid
    FROM rides r, ref
    WHERE r.subscriptionid IS NOT NULL AND r.endlockid IS NOT NULL
      AND r.endtime > r.starttime
      AND r.starttime::date >= ref.ref_date - INTERVAL '1 month'
)
SELECT lockid, COUNT(*) AS times_used
FROM usage
GROUP BY lockid
ORDER BY times_used DESC
LIMIT 10;

-- 9b. Own question S1: departures minus arrivals per station.
-- Only valid rides with both a start and an end lock.
-- Found: non-empty list with positive and negative differences.
SELECT COALESCE(d.stationid, a.stationid)              AS stationid,
       COALESCE(d.departures, 0)                       AS departures,
       COALESCE(a.arrivals, 0)                         AS arrivals,
       COALESCE(d.departures, 0) - COALESCE(a.arrivals, 0) AS difference
FROM (SELECT l.stationid, COUNT(*) AS departures
      FROM rides r JOIN locks l ON r.startlockid = l.lockid
      WHERE r.subscriptionid IS NOT NULL AND r.endlockid IS NOT NULL
        AND r.endtime > r.starttime
      GROUP BY l.stationid) d
FULL JOIN
     (SELECT l.stationid, COUNT(*) AS arrivals
      FROM rides r JOIN locks l ON r.endlockid = l.lockid
      WHERE r.subscriptionid IS NOT NULL AND r.startlockid IS NOT NULL
        AND r.endtime > r.starttime
      GROUP BY l.stationid) a
  ON d.stationid = a.stationid
ORDER BY ABS(COALESCE(d.departures, 0) - COALESCE(a.arrivals, 0)) DESC
LIMIT 10;

-- 9c. Own question S2: rides per active customer per customer month.
-- Customer month 0 = month of the first valid ride; grouped on userid.
-- Found: ~8.5 rides/month (months 1-11), sharp drop after month 12.
WITH cr AS (
    SELECT s.userid, r.starttime
    FROM rides r
    JOIN subscriptions s ON r.subscriptionid = s.subscriptionid
    WHERE r.endtime > r.starttime
),
first_month AS (
    SELECT userid, date_trunc('month', MIN(starttime)) AS m0
    FROM cr
    GROUP BY userid
)
SELECT EXTRACT(YEAR  FROM age(date_trunc('month', c.starttime), f.m0)) * 12
     + EXTRACT(MONTH FROM age(date_trunc('month', c.starttime), f.m0)) AS customer_month,
       COUNT(*)                                                       AS rides,
       COUNT(DISTINCT c.userid)                                       AS active_customers,
       ROUND(COUNT(*)::numeric / COUNT(DISTINCT c.userid), 2)         AS rides_per_active_customer
FROM cr c
JOIN first_month f ON c.userid = f.userid
GROUP BY 1
ORDER BY 1
LIMIT 24;

-- 9d. Own question S2: usage in the 6 months before a customer stops.
-- Stopped = last valid ride before the reference date - 6 months
--           (reference date = last ride; 2023-03-15 for the test data).
-- Found: ~8.5 rides/customer until the last month -> customers stop abruptly.
WITH cr AS (
    SELECT s.userid, r.starttime
    FROM rides r
    JOIN subscriptions s ON r.subscriptionid = s.subscriptionid
    WHERE r.endtime > r.starttime
),
ref AS (
    SELECT MAX(starttime)::date AS ref_date FROM cr
),
last_month AS (
    SELECT c.userid, date_trunc('month', MAX(c.starttime)) AS m_last
    FROM cr c, ref
    GROUP BY c.userid, ref.ref_date
    HAVING MAX(c.starttime) < ref.ref_date - INTERVAL '6 months'
)
SELECT EXTRACT(YEAR  FROM age(l.m_last, date_trunc('month', c.starttime))) * 12
     + EXTRACT(MONTH FROM age(l.m_last, date_trunc('month', c.starttime))) AS months_before_stop,
       COUNT(*)                 AS rides,
       COUNT(DISTINCT c.userid) AS customers
FROM cr c
JOIN last_month l ON c.userid = l.userid
WHERE c.starttime >= l.m_last - INTERVAL '6 months'
GROUP BY 1
ORDER BY 1 DESC;


-- 9e. Customers who ride again after a break of at least 6 months.
-- Found: 3,504 -> a stopped customer is a snapshot (see "Gestopte klant").
WITH cr AS (
    SELECT s.userid,
           r.starttime,
           LAG(r.starttime) OVER (PARTITION BY s.userid ORDER BY r.starttime) AS previous_ride
    FROM rides r
    JOIN subscriptions s ON r.subscriptionid = s.subscriptionid
    WHERE r.endtime > r.starttime
)
SELECT COUNT(DISTINCT userid) AS customers_returning_after_6_months
FROM cr
WHERE starttime - previous_ride >= INTERVAL '6 months';


-- =====================================================================
-- 10. Subscriptions (background for S2's question, not in the star)
-- =====================================================================

-- 10a. Subscription types.
-- Found: 1 DAG, 2 MAAND, 3 JAAR (documentation mentions a week pass).
SELECT * FROM subscription_types;

-- 10b. Subscriptions per type.
-- Found: 11,341 DAG, 11,536 MAAND, 55,371 JAAR.
SELECT subscriptiontypeid, COUNT(*) AS subscriptions
FROM subscriptions
GROUP BY 1
ORDER BY 1;

-- 10c. Number of subscriptions per customer.
-- Found: 47,848 with 1, 6,056 with 2, 6,096 with 3.
SELECT subscription_count, COUNT(*) AS customers
FROM (SELECT userid, COUNT(*) AS subscription_count
      FROM subscriptions
      GROUP BY userid) x
GROUP BY 1
ORDER BY 1;

-- 10d. Most common subscription sequences (customers with > 1).
-- Found: mostly year-pass renewals (3 -> 3, 3 -> 3 -> 3, ...).
SELECT sequence, COUNT(*) AS customers
FROM (SELECT userid,
             STRING_AGG(subscriptiontypeid::text, ' -> ' ORDER BY validfrom) AS sequence
      FROM subscriptions
      GROUP BY userid
      HAVING COUNT(*) > 1) x
GROUP BY sequence
ORDER BY customers DESC
LIMIT 10;

-- 10e. Do rides fall within their subscription's validity?
-- Found: 0 rides outside validity; many subscriptions never used
--        (84% DAG, 43% MAAND, 19% JAAR) -> explains the month-12 drop.
WITH sr AS (
    SELECT s.subscriptionid,
           s.subscriptiontypeid,
           COUNT(r.rideid) AS rides,
           COUNT(r.rideid) FILTER (
               WHERE r.starttime < s.validfrom
                  OR r.starttime >= s.validfrom + CASE s.subscriptiontypeid
                                                      WHEN 1 THEN INTERVAL '1 day'
                                                      WHEN 2 THEN INTERVAL '1 month'
                                                      ELSE        INTERVAL '1 year'
                                                  END
           ) AS outside_validity
    FROM subscriptions s
    LEFT JOIN rides r
           ON r.subscriptionid = s.subscriptionid
          AND r.endtime > r.starttime
    GROUP BY s.subscriptionid, s.subscriptiontypeid
)
SELECT subscriptiontypeid,
       COUNT(*)                         AS subscriptions,
       COUNT(*) FILTER (WHERE rides = 0) AS without_rides,
       SUM(rides)                       AS rides,
       SUM(outside_validity)            AS rides_outside_validity
FROM sr
GROUP BY subscriptiontypeid
ORDER BY subscriptiontypeid;


-- =====================================================================
-- 11. Cleanup of the source (client's request, see "Invalid rides" in analysis.md §2.3)
-- Rides with a duration of 0 or a negative duration are a simulation error.
-- WARNING: this deletes rows. Already executed on the velo database;
-- running it again deletes nothing. Rebuild fact_ride afterwards.
-- =====================================================================

delete FROM rides
WHERE starttime = endtime
  or  endtime < starttime;