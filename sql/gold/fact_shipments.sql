-- Gold Fact: fact_shipments
-- Grain: one row per validated shipment_id
SELECT
    s.shipment_id,
    s.plant_id,
    s.supplier_id,
    CAST(date_format(s.ship_date, 'yyyyMMdd') AS INT) AS ship_date_key,
    s.ship_date,
    s.material_code,
    s.transport_mode,
    s.delivery_status,
    CAST(s.quantity_mt AS DOUBLE) AS quantity_mt,
    CAST(s.freight_cost_usd AS DOUBLE) AS freight_cost_usd,
    ROUND(s.freight_cost_usd / NULLIF(s.quantity_mt, 0), 2) AS freight_cost_per_mt,
    CAST(s.distance_km AS DOUBLE) AS distance_km,
    CAST(s.on_time_flag AS BOOLEAN) AS on_time_flag,
    -- Mode-specific kg CO2e per tonne-km (illustrative GHG freight factors)
    ROUND(
        s.quantity_mt * s.distance_km * CASE UPPER(s.transport_mode)
            WHEN 'TRUCK' THEN 0.096
            WHEN 'RAIL' THEN 0.028
            WHEN 'BARGE' THEN 0.031
            WHEN 'OCEAN' THEN 0.016
            ELSE 0.060
        END,
        2
    ) AS estimated_freight_kg_co2e,
    CAST(s.updated_at AS TIMESTAMP) AS source_updated_at,
    current_timestamp() AS _gold_loaded_at
FROM silver_plant_shipments s
INNER JOIN dim_plant p
    ON s.plant_id = p.plant_id
LEFT JOIN dim_supplier sup
    ON s.supplier_id = sup.supplier_id
