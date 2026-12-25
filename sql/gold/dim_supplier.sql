-- Gold Dimension: dim_supplier
-- Source: silver_supplier_compliance_api (ingested from paginated REST API)
SELECT
    CAST(supplier_id AS STRING) AS supplier_id,
    CAST(supplier_name AS STRING) AS supplier_name,
    CAST(region AS STRING) AS region,
    CAST(tier AS STRING) AS tier,
    CAST(esg_rating AS STRING) AS esg_rating,
    CASE UPPER(esg_rating)
        WHEN 'A' THEN 95.0
        WHEN 'B' THEN 82.0
        WHEN 'C' THEN 68.0
        WHEN 'D' THEN 50.0
        ELSE NULL
    END AS esg_score_numeric,
    CAST(iso14001_certified AS BOOLEAN) AS iso14001_certified,
    CAST(safety_score AS DOUBLE) AS safety_score,
    CAST(lead_time_days AS INT) AS lead_time_days,
    CAST(compliance_status AS STRING) AS compliance_status,
    CASE
        WHEN UPPER(compliance_status) = 'APPROVED' AND CAST(iso14001_certified AS BOOLEAN) = TRUE THEN TRUE
        ELSE FALSE
    END AS is_preferred_compliant_supplier,
    CAST(updated_at AS TIMESTAMP) AS source_updated_at,
    current_timestamp() AS _gold_loaded_at
FROM silver_supplier_compliance_api
