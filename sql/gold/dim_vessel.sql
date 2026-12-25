-- One row per vessel in the register
SELECT
    imo_number,
    vessel_name,
    client,
    vessel_type,
    deadweight_t,
    updated_at AS source_updated_at,
    current_timestamp() AS _gold_loaded_at
FROM silver_vessels
