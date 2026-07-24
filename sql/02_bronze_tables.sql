-- ==============================================================================
-- PROSES DROP & CREATE TABLE
-- ==============================================================================

DROP TABLE IF EXISTS bronze.raw_taxi_zones;

CREATE TABLE IF NOT EXISTS bronze.raw_taxi_zones (
    "LocationID" INT PRIMARY KEY,
    "Borough" VARCHAR(255) NOT NULL,
    "Zone" VARCHAR(255) NOT NULL,
    "service_zone" VARCHAR(255)
);

-- ==============================================================================
-- PROSES EXTRACT & LOAD TO DB
-- ==============================================================================

COPY bronze.raw_taxi_zones
FROM '/var/lib/postgresql/data_lake/raw/taxi_zone_lookup.csv' 
DELIMITER ',' 
CSV HEADER;

ALTER TABLE bronze.raw_taxi_trips ALTER COLUMN "PULocationID" TYPE INT USING "PULocationID"::integer;
ALTER TABLE bronze.raw_taxi_trips ALTER COLUMN "DOLocationID" TYPE INT USING "DOLocationID"::integer;

ALTER TABLE bronze.raw_taxi_trips DROP CONSTRAINT IF EXISTS fk_pickup_location;
ALTER TABLE bronze.raw_taxi_trips DROP CONSTRAINT IF EXISTS fk_dropoff_location;

ALTER TABLE bronze.raw_taxi_trips
ADD CONSTRAINT fk_pickup_location 
FOREIGN KEY ("PULocationID") REFERENCES bronze.raw_taxi_zones("LocationID");

ALTER TABLE bronze.raw_taxi_trips
ADD CONSTRAINT fk_dropoff_location 
FOREIGN KEY ("DOLocationID") REFERENCES bronze.raw_taxi_zones("LocationID");