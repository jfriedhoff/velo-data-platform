-- Straight-line distance in km between two points (latitude, longitude), used for fact_ride.distance_km.
-- Fix for distance 0: with equal points, rounding errors can push the ACOS argument just above 1,
-- which raises "input is out of range". LEAST(1, ...) caps the argument at 1, so ACOS(1) = 0.
-- Install: docker exec -i postgres psql -U postgres -d velo < DWH/helper_functions/haversine_km.sql
CREATE OR REPLACE FUNCTION haversine_km(lat1 numeric, lon1 numeric, lat2 numeric, lon2 numeric)
RETURNS numeric AS $$
DECLARE
   distance numeric;
BEGIN
   SELECT 6371 * ACOS(LEAST(1,
      COS(radians(lat1))
    * COS(radians(lat2))
    * COS(radians(lon2) - radians(lon1))
    + SIN(radians(lat1)) * SIN(radians(lat2))))
   INTO distance;
   RETURN distance;
END;
$$ LANGUAGE plpgsql IMMUTABLE;
