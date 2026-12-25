-- Monthly totals per client, by departure month
SELECT
    d.year_month,
    f.client,
    COUNT(*) AS voyages,
    ROUND(SUM(f.distance_nm), 0) AS distance_nm,
    ROUND(SUM(f.fuel_t), 1) AS fuel_t,
    ROUND(SUM(f.reported_co2_t), 1) AS reported_co2_t,
    SUM(CASE WHEN f.verification_status = 'VERIFIED' THEN 1 ELSE 0 END) AS verified_voyages
FROM fact_voyages f
INNER JOIN dim_date d
    ON f.departure_date_key = d.date_key
GROUP BY d.year_month, f.client
