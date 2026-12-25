-- One row per voyage (imo_number + voyage_no), whichever client sent it.
-- LEFT JOINs keep voyages whose ship or verification is missing, so report_voyages_to_review can list them.
WITH voyages AS (
    SELECT
        *,
        -- IMO default CO2 factors, tonnes of CO2 per tonne of fuel: HFO 3.114, MGO 3.206
        ROUND(COALESCE(hfo_t, 0) * 3.114 + COALESCE(mgo_t, 0) * 3.206, 1) AS reported_co2_t
    FROM silver_voyages
)
SELECT
    v.imo_number,
    v.voyage_no,
    COALESCE(d.client, 'Not in register') AS client,
    COALESCE(d.vessel_name, 'Not in register') AS vessel_name,
    CAST(date_format(v.departure_date, 'yyyyMMdd') AS INT) AS departure_date_key,
    v.departure_date,
    v.arrival_date,
    v.departure_port,
    v.arrival_port,
    v.voyage_status,
    v.distance_nm,
    ROUND(COALESCE(v.hfo_t, 0) + COALESCE(v.mgo_t, 0), 1) AS fuel_t,
    v.reported_co2_t,
    COALESCE(c.verification_status, 'NONE') AS verification_status,
    c.verified_co2_t,
    ROUND((v.reported_co2_t - c.verified_co2_t) * 100.0 / NULLIF(c.verified_co2_t, 0), 1) AS co2_difference_pct,
    v._pipeline_name AS source_name,
    v.updated_at AS source_updated_at,
    current_timestamp() AS _gold_loaded_at
FROM voyages v
LEFT JOIN dim_vessel d
    ON v.imo_number = d.imo_number
LEFT JOIN silver_verifications c
    ON v.imo_number = c.imo_number AND v.voyage_no = c.voyage_no
