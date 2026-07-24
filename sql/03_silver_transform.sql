-- ==============================================================================
-- PROSES TRANSFORM COLUMN CAMELCASE TO SNAKECASE
-- ==============================================================================

CREATE OR REPLACE FUNCTION silver.run_transformation_pipeline()
RETURNS void AS $$
DECLARE
    t_record RECORD;
    c_record RECORD;
    select_clause TEXT;
    new_col_name TEXT;
    query_str TEXT;
    target_table_name TEXT;
BEGIN
    -- Loop menyisir setiap TABEL yang ada di schema 'bronze'
    FOR t_record IN 
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = 'bronze' 
          AND table_type = 'BASE TABLE'
    LOOP
        select_clause := '';

        -- Loop menyisir setiap KOLOM untuk tabel yang sedang aktif di-loop
        FOR c_record IN 
            SELECT column_name 
            FROM information_schema.columns 
            WHERE table_schema = 'bronze' 
              AND table_name = t_record.table_name
            ORDER BY ordinal_position
        LOOP
            -- Proses konversi camelCase nama kolom ke snake_case
            new_col_name := regexp_replace(c_record.column_name, '([a-z0-9])([A-Z])', '\1_\2', 'g');
            new_col_name := regexp_replace(new_col_name, '([a-zA-Z])([0-9]+)', '\1_\2', 'g');
            new_col_name := lower(new_col_name);

            -- Susun bagian SELECT
            IF select_clause <> '' THEN
                select_clause := select_clause || ', ';
            END IF;
            select_clause := select_clause || format('%I AS %I', c_record.column_name, new_col_name);
        END LOOP;

        -- Nama tabel target
        IF t_record.table_name = 'raw_taxi_zones' THEN
            target_table_name := 'taxi_zones';
        ELSIF t_record.table_name = 'raw_taxi_trips' THEN
            target_table_name := 'temp_taxi_trips';
        ELSE
            target_table_name := t_record.table_name;
        END IF;

        -- Hapus tabel lama di silver jika ada
        EXECUTE format('DROP TABLE IF EXISTS silver.%I CASCADE', target_table_name);

        -- Eksekusi pembuatan tabel baru ke silver
        query_str := format('CREATE TABLE silver.%I AS SELECT %s FROM bronze.%I', target_table_name, select_clause, t_record.table_name);
        EXECUTE query_str;

        IF target_table_name = 'taxi_zones' THEN
            EXECUTE 'ALTER TABLE silver.taxi_zones ADD PRIMARY KEY (location_id)';
        END IF;

    END LOOP;

END;
$$ LANGUAGE plpgsql;

-- Eksekusi fungsinya
SELECT silver.run_transformation_pipeline();

-- Hapus fungsinya setelah selesai dipakai
DROP FUNCTION IF EXISTS silver.run_transformation_pipeline();

-- ==============================================================================
-- PROSES TRANSFORM CLEAN
-- ==============================================================================

DROP TABLE IF EXISTS silver.taxi_trips_cleaned CASCADE;
CREATE TABLE silver.taxi_trips_cleaned AS
WITH temp_taxi_trips AS (
SELECT 
    t.*,
    ROUND(
        (EXTRACT(EPOCH FROM (t.tpep_dropoff_datetime::timestamp - t.tpep_pickup_datetime::timestamp)) / 60)::numeric, 2) 
    AS trip_duration_minutes,
    t.tpep_pickup_datetime::date AS pickup_date,
    EXTRACT(HOUR FROM t.tpep_pickup_datetime) AS pickup_hour,
    TO_CHAR(t.tpep_pickup_datetime::timestamp, 'Day') AS pickup_day_name,
    CASE 
        WHEN EXTRACT(ISODOW FROM t.tpep_pickup_datetime::timestamp) IN (6, 7) THEN true 
        ELSE false 
    END AS is_weekend,
    CASE 
        WHEN EXTRACT(HOUR FROM tpep_pickup_datetime::timestamp) BETWEEN 0 AND 5 THEN 'Late Night'
        WHEN EXTRACT(HOUR FROM tpep_pickup_datetime::timestamp) BETWEEN 6 AND 10 THEN 'Morning'
        WHEN EXTRACT(HOUR FROM tpep_pickup_datetime::timestamp) BETWEEN 11 AND 15 THEN 'Afternoon'
        WHEN EXTRACT(HOUR FROM tpep_pickup_datetime::timestamp) BETWEEN 16 AND 18 THEN 'Evening'
        ELSE 'Night'
    END AS time_periode,
    l_pu.borough AS pickup_borough,
    l_pu.zone AS pickup_zone,
    l_pu.service_zone AS pickup_service_zone,
    l_do.borough AS dropoff_borough,
    l_do.zone AS dropoff_zone,
    l_do.service_zone AS dropoff_service_zone
FROM silver.temp_taxi_trips t
LEFT JOIN silver.taxi_zones l_pu ON t.pulocation_id = l_pu.location_id
LEFT JOIN silver.taxi_zones l_do ON t.dolocation_id = l_do.location_id
)
SELECT 
    ROW_NUMBER() OVER () AS trip_id,
    vendor_id, 
    tpep_pickup_datetime, 
    tpep_dropoff_datetime, 
    passenger_count, 
    trip_distance, 
    ratecode_id,
    CASE TRIM(store_and_fwd_flag::text)
        WHEN 'Y' THEN 'Store and Forward'
        WHEN 'N' THEN 'Normal'
        ELSE COALESCE(store_and_fwd_flag::text, 'Unknown')
    END AS store_and_fwd_flag, 
    pulocation_id, 
    dolocation_id,
    CASE TRIM(payment_type::text)
        WHEN '1' THEN 'Credit Card'
        WHEN '2' THEN 'Cash'
        WHEN '3' THEN 'No Charge'
        WHEN '4' THEN 'Dispute'
        WHEN '5' THEN 'Unknown'
        WHEN '6' THEN 'Voided Trip'
        ELSE COALESCE(payment_type::text, 'Unknown')
    END AS payment_type, 
    fare_amount, 
    extra, 
    mta_tax, 
    tip_amount, 
    tolls_amount, 
    improvement_surcharge, 
    total_amount, 
    congestion_surcharge, 
    airport_fee,
    trip_duration_minutes, 
    pickup_date, 
    pickup_hour,
    pickup_day_name, 
    is_weekend, 
    time_periode,
    pickup_borough, 
    pickup_zone, 
    pickup_service_zone, 
    dropoff_borough, 
    dropoff_zone, 
    dropoff_service_zone
FROM temp_taxi_trips
WHERE tpep_pickup_datetime < tpep_dropoff_datetime
  AND trip_distance > 0
  AND total_amount >= 0
  AND fare_amount >= 0;

UPDATE silver.taxi_trips_cleaned
SET 
    passenger_count         = COALESCE(passenger_count, -999),
    trip_distance           = COALESCE(trip_distance, -999),
    ratecode_id             = COALESCE(ratecode_id, -999),
    fare_amount             = COALESCE(fare_amount, -999),
    total_amount            = COALESCE(total_amount, -999),
    tip_amount              = COALESCE(tip_amount, -999),
    tolls_amount            = COALESCE(tolls_amount, -999),
    congestion_surcharge    = COALESCE(congestion_surcharge, -999),
    airport_fee             = COALESCE(airport_fee, -999);

ALTER TABLE silver.taxi_trips_cleaned 
ADD PRIMARY KEY (trip_id),
ALTER COLUMN vendor_id SET NOT NULL,
ALTER COLUMN tpep_pickup_datetime SET NOT NULL,
ALTER COLUMN tpep_dropoff_datetime SET NOT NULL,
ALTER COLUMN pulocation_id SET NOT NULL,
ALTER COLUMN dolocation_id SET NOT NULL;

ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_passenger_count;
ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_trip_distance;
ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_ratecode_id;
ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_fare_amount;
ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_total_amount;
ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_tip_amount;
ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_tolls_amount;
ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_congestion_surcharge;
ALTER TABLE silver.taxi_trips_cleaned DROP CONSTRAINT IF EXISTS chk_airport_fee;

ALTER TABLE silver.taxi_trips_cleaned 
ADD CONSTRAINT chk_passenger_count CHECK (passenger_count IS NOT NULL AND (passenger_count >= 0 OR passenger_count = -999)),
ADD CONSTRAINT chk_trip_distance CHECK (trip_distance IS NOT NULL AND (trip_distance >= 0 OR trip_distance = -999)),
ADD CONSTRAINT chk_ratecode_id CHECK (ratecode_id IS NOT NULL AND (ratecode_id >= 0 OR ratecode_id = -999)),
ADD CONSTRAINT chk_fare_amount CHECK (fare_amount IS NOT NULL AND (fare_amount >= 0 OR fare_amount = -999)),
ADD CONSTRAINT chk_total_amount CHECK (total_amount IS NOT NULL AND (total_amount >= 0 OR total_amount = -999)),
ADD CONSTRAINT chk_tip_amount CHECK (tip_amount IS NOT NULL AND (tip_amount >= 0 OR tip_amount = -999)),
ADD CONSTRAINT chk_tolls_amount CHECK (tolls_amount IS NOT NULL AND (tolls_amount >= 0 OR tolls_amount = -999)),
ADD CONSTRAINT chk_congestion_surcharge CHECK (congestion_surcharge IS NOT NULL AND (congestion_surcharge >= 0 OR congestion_surcharge = -999)),
ADD CONSTRAINT chk_airport_fee CHECK (airport_fee IS NOT NULL AND (airport_fee >= 0 OR airport_fee = -999));

ALTER TABLE silver.taxi_trips_cleaned
ADD CONSTRAINT fk_pickup_location 
FOREIGN KEY (pulocation_id) REFERENCES silver.taxi_zones(location_id);

ALTER TABLE silver.taxi_trips_cleaned
ADD CONSTRAINT fk_dropoff_location 
FOREIGN KEY (dolocation_id) REFERENCES silver.taxi_zones(location_id);

-- ==============================================================================
-- PROSES TRANSFORM DATA QUALITY
-- ==============================================================================

DROP TABLE IF EXISTS silver.data_quality_issues CASCADE;

CREATE TABLE silver.data_quality_issues AS
WITH temp_issues AS (
SELECT
    t.*,
    CASE
        WHEN t.tpep_pickup_datetime >= t.tpep_dropoff_datetime THEN 'duration invalid'
        WHEN t.trip_distance <= 0 THEN 'distance invalid'
        WHEN t.total_amount < 0 THEN 'amount negative'
        WHEN t.fare_amount < 0 THEN 'fare negative'
        ELSE 'valid'
    END AS error_type
FROM silver.temp_taxi_trips t
)
SELECT * FROM temp_issues
WHERE error_type != 'valid'
    OR tpep_pickup_datetime >= tpep_dropoff_datetime
    OR trip_distance <= 0
    OR total_amount < 0
    OR fare_amount < 0;

DROP TABLE IF EXISTS silver.temp_taxi_trips CASCADE;