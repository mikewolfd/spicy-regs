-- Bind these table names to releases with compatible county boundaries.
-- Supply disjoint FSA strata and a reviewed commodity crosswalk.
-- Compare individual yield and revenue plans only. Exclude supplemental
-- coverage, companion acres, residual counties and non-acre quantities.
WITH planted AS (
    SELECT county_fips, program_year AS commodity_year, rma_commodity_code AS commodity_code,
           CASE WHEN count(planted_acres) = count(*) THEN sum(planted_acres) END AS planted_acres
    FROM usda_fsa_578
    WHERE rma_commodity_code IS NOT NULL
    GROUP BY 1, 2, 3
), insured AS (
    SELECT county_fips, commodity_year, commodity_code,
           bool_and(is_settled_crop_year) AS is_settled_crop_year,
           CASE WHEN count(insured_acres) = count(*) THEN sum(insured_acres) END AS insured_acres
    FROM usda_rma_sob_county_crop
    WHERE NOT is_residual_all_other_county
      AND insurance_plan_code IN ('01', '02', '03')
      AND lower(quantity_type) = 'acres'
    GROUP BY 1, 2, 3
)
SELECT county_fips, commodity_year, commodity_code, is_settled_crop_year,
       insured_acres, planted_acres,
       CASE WHEN planted_acres > 0 THEN insured_acres / planted_acres END AS insured_to_planted,
       CASE WHEN planted_acres > 0 THEN insured_acres > planted_acres END AS review_excess
FROM planted LEFT JOIN insured USING (county_fips, commodity_year, commodity_code)
ORDER BY 1, 2, 3
