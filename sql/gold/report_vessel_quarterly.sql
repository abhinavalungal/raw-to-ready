-- Quarterly emissions and efficiency per registered vessel, by departure quarter
SELECT
    d.fiscal_quarter AS quarter,
    v.client,
    v.vessel_name,
    v.vessel_type,
    COUNT(*) AS voyages,
    ROUND(SUM(f.distance_nm), 0) AS distance_nm,
    ROUND(SUM(f.fuel_t), 1) AS fuel_t,
    ROUND(SUM(f.reported_co2_t), 1) AS reported_co2_t,
    -- Annual Efficiency Ratio formula: grams of CO2 per deadweight tonne and nautical mile
    ROUND(SUM(f.reported_co2_t) * 1000000 / NULLIF(v.deadweight_t * SUM(f.distance_nm), 0), 2) AS g_co2_per_dwt_nm
FROM fact_voyages f
INNER JOIN dim_vessel v
    ON f.imo_number = v.imo_number
INNER JOIN dim_date d
    ON f.departure_date_key = d.date_key
GROUP BY d.fiscal_quarter, v.client, v.vessel_name, v.vessel_type, v.deadweight_t
