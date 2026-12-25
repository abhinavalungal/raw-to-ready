-- Gold KPI Aggregation: kpi_plant_sustainability_quarterly
-- Quarterly Scope 1/2 CO2e emissions, energy intensity, and sensor calibration KPIs
SELECT
    d.fiscal_quarter,
    p.region,
    p.plant_id,
    p.plant_name,
    COUNT(DISTINCT f.reading_id) AS total_readings,
    ROUND(SUM(f.production_output_mt), 2) AS total_production_mt,
    ROUND(SUM(f.energy_mwh), 2) AS total_energy_mwh,
    ROUND(SUM(f.scope1_co2e_mt), 2) AS total_scope1_co2e_mt,
    ROUND(SUM(f.scope2_co2e_mt), 2) AS total_scope2_co2e_mt,
    ROUND(SUM(f.total_co2e_mt), 2) AS total_co2e_mt,
    ROUND(SUM(f.total_co2e_mt) / NULLIF(SUM(f.production_output_mt), 0), 4) AS emissions_intensity_co2e_per_mt,
    ROUND(SUM(f.energy_mwh) / NULLIF(SUM(f.production_output_mt), 0), 4) AS energy_intensity_mwh_per_mt,
    ROUND(
        AVG(CASE WHEN UPPER(f.calibration_status) IN ('OK', 'RECALIBRATED') THEN 100.0 ELSE 0.0 END),
        2
    ) AS calibrated_readings_pct
FROM fact_plant_emissions f
INNER JOIN dim_date d
    ON f.reading_date_key = d.date_key
INNER JOIN dim_plant p
    ON f.plant_id = p.plant_id
GROUP BY
    d.fiscal_quarter,
    p.region,
    p.plant_id,
    p.plant_name
