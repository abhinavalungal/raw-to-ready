-- Gold Dimension: dim_plant
-- Source: silver_plants_ref
SELECT
    CAST(plant_id AS STRING) AS plant_id,
    CAST(plant_name AS STRING) AS plant_name,
    CAST(region AS STRING) AS region,
    CAST(country AS STRING) AS country,
    CAST(facility_type AS STRING) AS facility_type,
    CAST(primary_business_unit AS STRING) AS primary_business_unit,
    CAST(capacity_ktpa AS DOUBLE) AS capacity_ktpa,
    CAST(updated_at AS TIMESTAMP) AS source_updated_at,
    current_timestamp() AS _gold_loaded_at
FROM silver_plants_ref
