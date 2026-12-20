from pyspark import pipelines as dp
from pyspark.sql import functions as F
from common import scheme_key_expr
from intervention_registry import EU_INTERVENTION_REGISTRY

@dp.materialized_view(
    name="eu_cap_subsidy.gold.dim_scheme",
    comment="EU CAP intervention scheme from the canonical registry: one row per canonicalintervention_code"
)

@dp.expect_all_or_fail(
    {
        "scheme_key present": "scheme_key IS NOT NULL",
        "canonical code present": "canonical_intervention_code IS NOT NULL AND TRIM(canonical_intervention_code) != ''",
        "classification complete": "intervention_name IS NOT NULL AND level_1 IS NOT NULL AND level_2 IS NOT NULL AND is_agricultural_support IS NOT NULL",
        "legacy flag matches replaced_by": "is_legacy = (replaced_by IS NOT NULL)",
        "code does not replace itself": "replaced_by IS NULL OR replaced_by != canonical_intervention_code"
    }
)

def dim_scheme():

    rows= [
        (
            code, 
            cfg["description"],
            cfg["level_1"],
            cfg["level_2"],
            bool(cfg["is_agricultural_support"]),
            "replaced_by" in cfg,
            cfg.get("replaced_by"),
        )
        for code, cfg in EU_INTERVENTION_REGISTRY.items()
    ]

    df= spark.createDataFrame(
        rows,
        [
            "canonical_intervention_code",
            "intervention_name",
            "level_1",
            "level_2",
            "is_agricultural_support",
            "is_legacy",
            "replaced_by"
        ]
    )

    return (
      df.withColumn("scheme_key", scheme_key_expr(F.col("canonical_intervention_code")))
      .select(
          "scheme_key",
          "canonical_intervention_code",
          "intervention_name",
          "level_1",
          "level_2",
          "is_agricultural_support",
          "is_legacy",
          "replaced_by"
      )
    )
    