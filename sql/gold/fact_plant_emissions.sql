-- Gold Fact: fact_plant_emissions
-- Grain: one row per validated telemetry reading_id
SELECT
    t.reading_id,
    t.plant_id,
    t.unit_id,
    CAST(date_format(t.reading_date, 'yyyyMMdd') AS INT) AS reading_date_key,
    t.reading_date,
    CAST(t.energy_mwh AS DOUBLE) AS energy_mwh,
    CAST(t.steam_mmbtu AS DOUBLE) AS steam_mmbtu,
    CAST(t.scope1_co2e_mt AS DOUBLE) AS scope1_co2e_mt,
    CAST(t.scope2_co2e_mt AS DOUBLE) AS scope2_co2e_mt,
    ROUND(t.scope1_co2e_mt + t.scope2_co2e_mt, 2) AS total_co2e_mt,
    CAST(t.production_output_mt AS DOUBLE) AS production_output_mt,
    ROUND((t.scope1_co2e_mt + t.scope2_co2e_mt) / NULLIF(t.production_output_mt, 0), 4) AS emissions_intensity_co2e_per_mt,
    ROUND(t.energy_mwh / NULLIF(t.production_output_mt, 0), 4) AS energy_intensity_mwh_per_mt,
    t.sensor_source,
    t.calibration_status,
    CAST(t.updated_at AS TIMESTAMP) AS source_updated_at,
    current_timestamp() AS _gold_loaded_at
FROM silver_plant_telemetry t
INNER JOIN dim_plant p
    ON t.plant_id = p.plant_id
