-- landing parquet vs silver tables + silver_quarantine reconciliation
-- run after silver ingestion, before the gold pipeline. keep out of pipeline source dirs
-- new year: no change. new country: add a select to `landing` and `silver`

WITH landing AS (
  SELECT 'SPAIN' AS country, CAST(year AS INT) AS year, COUNT(*) AS n,
         SUM(total_eagf_income_support) AS eagf, SUM(total_eafrd_income_support) AS eafrd,
         SUM(national_cofunding_amount) AS cof
  FROM read_files('/Volumes/eu_cap_subsidy/silver/silver_landing/SPAIN/',
                  format => 'parquet', pathGlobFilter => '*.parquet')
  GROUP BY 1, 2
  UNION ALL
  SELECT 'GERMANY', CAST(year AS INT), COUNT(*),
         SUM(total_eagf_income_support), SUM(total_eafrd_income_support), SUM(national_cofunding_amount)
  FROM read_files('/Volumes/eu_cap_subsidy/silver/silver_landing/GERMANY/',
                  format => 'parquet', pathGlobFilter => '*.parquet')
  GROUP BY 1, 2
  UNION ALL
  SELECT 'IRELAND', CAST(year AS INT), COUNT(*),
         SUM(total_eagf_income_support), SUM(total_eafrd_income_support), SUM(national_cofunding_amount)
  FROM read_files('/Volumes/eu_cap_subsidy/silver/silver_landing/IRELAND/',
                  format => 'parquet', pathGlobFilter => '*.parquet')
  GROUP BY 1, 2
),
silver AS (
  SELECT 'SPAIN' AS country, year, COUNT(*) AS n,
         SUM(total_eagf_income_support) AS eagf, SUM(total_eafrd_income_support) AS eafrd,
         SUM(national_cofunding_amount) AS cof
  FROM eu_cap_subsidy.silver.spain_cap_subsidies GROUP BY 1, 2
  UNION ALL
  SELECT 'GERMANY', year, COUNT(*),
         SUM(total_eagf_income_support), SUM(total_eafrd_income_support), SUM(national_cofunding_amount)
  FROM eu_cap_subsidy.silver.germany_cap_subsidies GROUP BY 1, 2
  UNION ALL
  SELECT 'IRELAND', year, COUNT(*),
         SUM(total_eagf_income_support), SUM(total_eafrd_income_support), SUM(national_cofunding_amount)
  FROM eu_cap_subsidy.silver.ireland_cap_subsidies GROUP BY 1, 2
),
quar AS (
  SELECT country, year, COUNT(*) AS n,
         SUM(total_eagf_income_support) AS eagf, SUM(total_eafrd_income_support) AS eafrd,
         SUM(national_cofunding_amount) AS cof
  FROM eu_cap_subsidy.silver.silver_quarantine
  GROUP BY 1, 2
),
cmp AS (
  SELECT l.country, l.year,
         l.n     - (COALESCE(s.n, 0)     + COALESCE(q.n, 0))     AS row_diff,
         l.eagf  - (COALESCE(s.eagf, 0)  + COALESCE(q.eagf, 0))  AS eagf_diff,
         l.eafrd - (COALESCE(s.eafrd, 0) + COALESCE(q.eafrd, 0)) AS eafrd_diff,
         l.cof   - (COALESCE(s.cof, 0)   + COALESCE(q.cof, 0))   AS cof_diff
  FROM landing l
  LEFT JOIN silver s ON s.country = l.country AND s.year = l.year
  LEFT JOIN quar   q ON q.country = l.country AND q.year = l.year
)
SELECT assert_true(
         (SELECT COUNT(*) FROM cmp WHERE row_diff <> 0
                 OR ABS(eagf_diff)  > 1.0
                 OR ABS(eafrd_diff) > 1.0
                 OR ABS(cof_diff)   > 1.0) = 0
         AND (SELECT COUNT(*) FROM silver s LEFT ANTI JOIN landing l
              ON l.country = s.country AND l.year = s.year) = 0
         AND (SELECT COUNT(*) FROM quar q LEFT ANTI JOIN landing l
              ON l.country = q.country AND l.year = q.year) = 0,
         'silver+quarantine does not reconcile to landing - diffs: SELECT * FROM cmp ORDER BY country, year'
       ) AS reconciled;
