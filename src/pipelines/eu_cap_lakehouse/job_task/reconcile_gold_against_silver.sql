-- silver vs gold fact + gold_quarantine reconciliation
-- run after the gold pipeline; keep out of the pipeline source dirs
-- silver amounts are double, gold decimal(18,3) -> small drift ok (tol 1.0)
-- new year: no change. new country: add a select to `silver`

WITH silver AS (
  SELECT CONCAT('SPAIN_', CAST(year AS STRING)) AS dataset_id, COUNT(*) AS n,
         SUM(total_eagf_income_support) AS eagf, SUM(total_eafrd_income_support) AS eafrd,
         SUM(national_cofunding_amount) AS cof
  FROM eu_cap_subsidy.silver.spain_cap_subsidies GROUP BY 1
  UNION ALL
  SELECT CONCAT('GERMANY_', CAST(year AS STRING)), COUNT(*),
         SUM(total_eagf_income_support), SUM(total_eafrd_income_support), SUM(national_cofunding_amount)
  FROM eu_cap_subsidy.silver.germany_cap_subsidies GROUP BY 1
  UNION ALL
  SELECT CONCAT('IRELAND_', CAST(year AS STRING)), COUNT(*),
         SUM(total_eagf_income_support), SUM(total_eafrd_income_support), SUM(national_cofunding_amount)
  FROM eu_cap_subsidy.silver.ireland_cap_subsidies GROUP BY 1
),
fact AS (
  SELECT CONCAT(country, '_', CAST(year AS STRING)) AS dataset_id,
         SUM(payment_count) AS n,
         SUM(total_eagf_income_support) AS eagf, SUM(total_eafrd_income_support) AS eafrd,
         SUM(national_cofunding_amount) AS cof
  FROM eu_cap_subsidy.gold.fact_subsidy
  GROUP BY 1
),
quar AS (
  SELECT dataset_id, COUNT(*) AS n,
         SUM(total_eagf_income_support) AS eagf, SUM(total_eafrd_income_support) AS eafrd,
         SUM(national_cofunding_amount) AS cof
  FROM eu_cap_subsidy.gold.fact_subsidy_quarantine
  GROUP BY 1
),
gold_ids AS (
  SELECT dataset_id FROM fact
  UNION
  SELECT dataset_id FROM quar
),
cmp AS (
  SELECT s.dataset_id,
         s.n     - (COALESCE(f.n, 0)     + COALESCE(q.n, 0))     AS row_diff,
         s.eagf  - (COALESCE(f.eagf, 0)  + COALESCE(q.eagf, 0))  AS eagf_diff,
         s.eafrd - (COALESCE(f.eafrd, 0) + COALESCE(q.eafrd, 0)) AS eafrd_diff,
         s.cof   - (COALESCE(f.cof, 0)   + COALESCE(q.cof, 0))   AS cof_diff
  FROM silver s
  LEFT JOIN fact f ON f.dataset_id = s.dataset_id
  LEFT JOIN quar q ON q.dataset_id = s.dataset_id
)
SELECT assert_true(
         (SELECT COUNT(*) FROM cmp WHERE row_diff <> 0
                 OR ABS(eagf_diff)  > 1.0
                 OR ABS(eafrd_diff) > 1.0
                 OR ABS(cof_diff)   > 1.0) = 0
         AND (SELECT COUNT(*) FROM gold_ids g
              LEFT ANTI JOIN silver s ON s.dataset_id = g.dataset_id) = 0,
         'gold fact+quarantine does not reconcile to silver - diffs: SELECT * FROM cmp ORDER BY dataset_id'
       ) AS reconciled;
