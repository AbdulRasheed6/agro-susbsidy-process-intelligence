"""private dq checks over the published gold tables.

each check is a private mv that stays empty while the data is valid; expect_or_fail
fails only the check's own flow, gold stays published. the independent check
against raw silver lives in job_task/reconcile_gold_against_silver.sql."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from common import placeholder_rows_expr

GRAIN_COLUMNS = [
    "beneficiary_key",
    "scheme_key",
    "country",
    "municipality",
    "year",
]


@dp.materialized_view(name="dq_fact_key_unique", private=True)
@dp.expect_or_fail("fact_subsidy_key is unique", "duplicate_count = 0")
def dq_fact_key_unique():
    return (
        spark.read.table("eu_cap_subsidy.gold.fact_subsidy")
        .groupBy("fact_subsidy_key")
        .agg(F.count(F.lit(1)).alias("duplicate_count"))
        .where(F.col("duplicate_count") > 1)
    )


@dp.materialized_view(name="dq_fact_grain_unique", private=True)
@dp.expect_or_fail("fact grain is unique", "duplicate_count = 0")
def dq_fact_grain_unique():
    return (
        spark.read.table("eu_cap_subsidy.gold.fact_subsidy")
        .groupBy(*GRAIN_COLUMNS)
        .agg(F.count(F.lit(1)).alias("duplicate_count"))
        .where(F.col("duplicate_count") > 1)
    )


@dp.materialized_view(name="dq_fact_fk_beneficiary", private=True)
@dp.expect_or_fail("every fact beneficiary exists in dim_beneficiary", "has_matching_beneficiary")
def dq_fact_fk_beneficiary():
    return (
        spark.read.table("eu_cap_subsidy.gold.fact_subsidy")
        .where(F.col("beneficiary_key").isNotNull())
        .join(spark.read.table("eu_cap_subsidy.gold.dim_beneficiary"), "beneficiary_key", "left_anti")
        .select("beneficiary_key", F.lit(False).alias("has_matching_beneficiary"))
    )


@dp.materialized_view(name="dq_fact_fk_scheme", private=True)
@dp.expect_or_fail("every fact scheme exists in dim_scheme", "has_matching_scheme")
def dq_fact_fk_scheme():
    return (
        spark.read.table("eu_cap_subsidy.gold.fact_subsidy")
        .where(F.col("scheme_key").isNotNull())
        .join(spark.read.table("eu_cap_subsidy.gold.dim_scheme"), "scheme_key", "left_anti")
        .select("scheme_key", F.lit(False).alias("has_matching_scheme"))
    )


@dp.materialized_view(name="dq_reconciliation", private=True)
@dp.expect_or_fail(
    "silver rows and amounts reconcile to fact + quarantine",
    "silver_rows = fact_payments + quarantine_rows "
    "AND silver_eagf = fact_eagf + quarantine_eagf "
    "AND silver_eafrd = fact_eafrd + quarantine_eafrd "
    "AND silver_cofunding = fact_cofunding + quarantine_cofunding",
)
def dq_reconciliation():
    # per dataset: silver rows/amounts = fact + quarantine.
    # rows compared via SUM(payment_count) (each silver row counted once);
    # decimal arithmetic is exact, so amounts are strict equalities.
    silver = (
        spark.read.table("silver_unified")
        .groupBy("dataset_id")
        .agg(
            F.count(F.lit(1)).alias("silver_rows"),
            F.sum("total_eagf_income_support").alias("silver_eagf"),
            F.sum("total_eafrd_income_support").alias("silver_eafrd"),
            F.sum("national_cofunding_amount").alias("silver_cofunding"),
        )
    )
    fact = (
        spark.read.table("eu_cap_subsidy.gold.fact_subsidy")
        .withColumn(
            "dataset_id",
            F.concat(F.col("country"), F.lit("_"), F.col("year").cast("string")),
        )
        .groupBy("dataset_id")
        .agg(
            F.sum("payment_count").alias("fact_payments"),
            F.sum("total_eagf_income_support").alias("fact_eagf"),
            F.sum("total_eafrd_income_support").alias("fact_eafrd"),
            F.sum("national_cofunding_amount").alias("fact_cofunding"),
        )
    )
    quarantine = (
        spark.read.table("eu_cap_subsidy.gold.fact_subsidy_quarantine")
        .groupBy("dataset_id")
        .agg(
            F.count(F.lit(1)).alias("quarantine_rows"),
            F.sum("total_eagf_income_support").alias("quarantine_eagf"),
            F.sum("total_eafrd_income_support").alias("quarantine_eafrd"),
            F.sum("national_cofunding_amount").alias("quarantine_cofunding"),
        )
    )

    joined = (
        silver.join(fact, "dataset_id", "left").join(quarantine, "dataset_id", "left")
    )
    return joined.select(
        "dataset_id",
        "silver_rows",
        F.coalesce(F.col("fact_payments"), F.lit(0)).alias("fact_payments"),
        F.coalesce(F.col("quarantine_rows"), F.lit(0)).alias("quarantine_rows"),
        "silver_eagf",
        F.coalesce(F.col("fact_eagf"), F.lit(0)).cast("decimal(28,3)").alias("fact_eagf"),
        F.coalesce(F.col("quarantine_eagf"), F.lit(0)).cast("decimal(28,3)").alias("quarantine_eagf"),
        "silver_eafrd",
        F.coalesce(F.col("fact_eafrd"), F.lit(0)).cast("decimal(28,3)").alias("fact_eafrd"),
        F.coalesce(F.col("quarantine_eafrd"), F.lit(0)).cast("decimal(28,3)").alias("quarantine_eafrd"),
        "silver_cofunding",
        F.coalesce(F.col("fact_cofunding"), F.lit(0)).cast("decimal(28,3)").alias("fact_cofunding"),
        F.coalesce(F.col("quarantine_cofunding"), F.lit(0)).cast("decimal(28,3)").alias("quarantine_cofunding"),
    )

@dp.materialized_view(name="dq_placeholders_absent", private=True)
@dp.expect_or_fail("no placeholder beneficiary or intervention code reached Gold", "is_placeholder = FALSE")
def dq_placeholders_absent():
    # safety net: silver ingestion drops placeholders, so this stays empty
    return (
        spark.read.table("silver_unified")
        .where(placeholder_rows_expr())
        .select("dataset_id", "beneficiary_name", "intervention_code", F.lit(True).alias("is_placeholder"))
    )