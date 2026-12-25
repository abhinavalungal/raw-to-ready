-- Voyages someone should look at, with the most serious reason first
SELECT *
FROM (
    SELECT
        client,
        vessel_name,
        imo_number,
        voyage_no,
        departure_date,
        reported_co2_t,
        verified_co2_t,
        co2_difference_pct,
        CASE
            WHEN vessel_name = 'Not in register' THEN 'Vessel is not in the register'
            WHEN verification_status = 'REJECTED' THEN 'Verifier rejected the report'
            WHEN ABS(co2_difference_pct) > 2 THEN 'Reported CO2 differs from the verified figure by more than 2%'
            WHEN verification_status = 'PENDING' THEN 'Verification is pending'
            WHEN verification_status = 'NONE' THEN 'No verification received'
        END AS reason
    FROM fact_voyages
)
WHERE reason IS NOT NULL
