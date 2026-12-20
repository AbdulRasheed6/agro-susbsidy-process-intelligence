"""fact_subsidy + fact_subsidy_quarantine.

grain: beneficiary_key + scheme_key + country + municipality + year.
measures: the three amounts (decimal(18,3)) summed + payment_count (silver rows aggregated).
negatives are legitimate (recoveries, e.g. II.11) and pass through.
placeholder or unmappable rows go to fact_subsidy_quarantine with a reason.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from common import AMOUNT_COLUMNS, fact_key_expr, quarantine_reason_expr


@dp.materialized_view(
    name="fact_subsidy_quarantine",
    comment="silver rows kept out of the fact (placeholder beneficiary/code, unmappable code), with reason",
)
@dp.expect_all(
    {
        "quarantine reason present": "quarantine_reason IS NOT NULL",
        "reason in known vocabulary": "quarantine_reason IN ('placeholder_beneficiary', 'placeholder_intervention_code', 'unmappable_intervention_code')",
    }
)
def fact_subsidy_quarantine():
    return (
        spark.read.table("silver_unified")
        .withColumn("quarantine_reason", quarantine_reason_expr())
        .where(F.col("quarantine_reason").isNotNull())
        .select(
            "dataset_id",
            "country",
            "year",
            "municipality",
            "beneficiary_name",
            "intervention_code",
            "canonical_intervention_code",
            "quarantine_reason",
            *AMOUNT_COLUMNS,
        )
    )


@dp.materialized_view(
    name="fact_subsidy",
    comment="CAP payments per beneficiary/scheme/country/municipality/year; summed amounts + payment_count",
    cluster_by=["country", "year"],
)
@dp.expect_all_or_fail(
    {
        "fact key present": "fact_subsidy_key IS NOT NULL",
        "beneficiary key present": "beneficiary_key IS NOT NULL",
        "scheme key present": "scheme_key IS NOT NULL",
        "country in scope": "country IN ('SPAIN', 'GERMANY', 'IRELAND')",
        "municipality present": "municipality IS NOT NULL AND TRIM(municipality) != ''",
        "year valid": "year >= 2023",
        "amounts present": "total_eagf_income_support IS NOT NULL AND total_eafrd_income_support IS NOT NULL AND national_cofunding_amount IS NOT NULL",
        "payment_count positive": "payment_count >= 1",
    }
)
def fact_subsidy():
    silver = (
        spark.read.table("silver_unified")
        .where(quarantine_reason_expr().isNull())
        .select(
            "country",
            "year",
            "municipality",
            "beneficiary_name",
            "canonical_intervention_code",
            *AMOUNT_COLUMNS,
        )
    )
    beneficiaries = spark.read.table("dim_beneficiary").select(
        "beneficiary_key",
        F.col("beneficiary_name").alias("b_beneficiary_name"),
        F.col("country").alias("b_country"),
    )
    schemes = spark.read.table("dim_scheme").select(
        "scheme_key",
        F.col("canonical_intervention_code").alias("s_canonical_intervention_code"),
    )

    joined = (
        silver.join(
            beneficiaries,
            (F.col("country") == F.col("b_country"))
            & (F.col("beneficiary_name") == F.col("b_beneficiary_name")),
            "left",
        ).join(
            schemes,
            F.col("canonical_intervention_code") == F.col("s_canonical_intervention_code"),
            "left",
        )
    )

    aggregated = joined.groupBy(
        "beneficiary_key",
        "scheme_key",
        "country",
        "municipality",
        "year",
    ).agg(
        F.sum("total_eagf_income_support").alias("total_eagf_income_support"),
        F.sum("total_eafrd_income_support").alias("total_eafrd_income_support"),
        F.sum("national_cofunding_amount").alias("national_cofunding_amount"),
        F.count(F.lit(1)).cast("long").alias("payment_count"),
    )

    return (
        aggregated.withColumn(
            "fact_subsidy_key",
            fact_key_expr(
                F.col("beneficiary_key"),
                F.col("scheme_key"),
                F.col("country"),
                F.col("municipality"),
                F.col("year"),
            ),
        ).select(
            "fact_subsidy_key",
            "beneficiary_key",
            "scheme_key",
            "country",
            "municipality",
            "year",
            F.col("total_eagf_income_support").cast("decimal(18,3)"),
            F.col("total_eafrd_income_support").cast("decimal(18,3)"),
            F.col("national_cofunding_amount").cast("decimal(18,3)"),
            "payment_count",
        )
    )