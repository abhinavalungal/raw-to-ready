-- Gold KPI Aggregation: kpi_supply_chain_monthly
-- Monthly operational freight, delivery performance, and supplier ESG KPIs by region and plant
SELECT
    d.year_month,
    p.region,
    p.plant_id,
    p.plant_name,
    COUNT(DISTINCT f.shipment_id) AS total_shipments,
    ROUND(SUM(f.quantity_mt), 2) AS total_volume_mt,
    ROUND(SUM(f.freight_cost_usd), 2) AS total_freight_usd,
    ROUND(SUM(f.freight_cost_usd) / NULLIF(SUM(f.quantity_mt), 0), 2) AS avg_freight_cost_per_mt,
    ROUND(AVG(CASE WHEN f.on_time_flag THEN 100.0 ELSE 0.0 END), 2) AS on_time_delivery_pct,
    SUM(CASE WHEN f.delivery_status = 'DELAYED' THEN 1 ELSE 0 END) AS delayed_shipments,
    ROUND(SUM(f.estimated_freight_kg_co2e), 2) AS total_freight_kg_co2e,
    ROUND(AVG(sup.esg_score_numeric), 2) AS avg_supplier_esg_score,
    ROUND(
        SUM(CASE WHEN sup.is_preferred_compliant_supplier THEN f.quantity_mt ELSE 0.0 END)
        * 100.0 / NULLIF(SUM(f.quantity_mt), 0),
        2
    ) AS preferred_compliant_volume_pct
FROM fact_shipments f
INNER JOIN dim_date d
    ON f.ship_date_key = d.date_key
INNER JOIN dim_plant p
    ON f.plant_id = p.plant_id
LEFT JOIN dim_supplier sup
    ON f.supplier_id = sup.supplier_id
GROUP BY
    d.year_month,
    p.region,
    p.plant_id,
    p.plant_name
