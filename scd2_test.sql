-- SCD2 test for dim_customer: customer 1 moves, and rides once more after the move.
-- Run once, after dim_customer and fact_ride are loaded:
-- Then run S2_02_DIM_CUSTOMER with run_date = date(2023, 9, 16) and S1_S2_04_FACT_RIDE (debug_mode = True).

-- 1. New address for customer 1 (old: Somméstraat 156)
UPDATE velo_users
SET street = 'Teststraat', number = '1'
WHERE userid = 1;

-- 2. A new ride of customer 1 on 2023-09-20: a copy of their last ride.
--    rideid is an identity column: the database generates the new, higher rideid.
INSERT INTO rides (startpoint, endpoint, starttime, endtime, vehicleid, subscriptionid, startlockid, endlockid)
SELECT r.startpoint,
       r.endpoint,
       TIMESTAMP '2023-09-20 10:00',
       TIMESTAMP '2023-09-20 10:00' + (r.endtime - r.starttime),
       r.vehicleid,
       r.subscriptionid,
       r.startlockid,
       r.endlockid
FROM rides r
WHERE r.rideid = (SELECT MAX(r2.rideid)
                  FROM rides r2
                  JOIN subscriptions s ON s.subscriptionid = r2.subscriptionid
                  WHERE s.userid = 1);

-- Undo, then rebuild dim_customer and fact_ride:
-- DELETE FROM rides WHERE starttime = TIMESTAMP '2023-09-20 10:00';
-- UPDATE velo_users SET street = 'Somméstraat', number = '156' WHERE userid = 1;