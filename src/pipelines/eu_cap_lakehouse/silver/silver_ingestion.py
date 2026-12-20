from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_ROOT = "/Volumes/eu_cap_subsidy/silver/silver_landing"
COUNTRIES = ["SPAIN", "GERMANY", "IRELAND"]

# placeholder values, matched trimmed+upper-cased. keep in sync with gold/common.py
BAD_INTERVENTION_CODES = ["22400 - Monzón", "UNKNOWN", "N/A"]
BAD_BENEFICIARIES = [
    "N/A",
    "UNKNOWN",
    "prepare and implement Operational Group operations of the European Innovation Partnership for agricultural productivity and sustainability;",
]

QUARANTINE_TABLE = "silver_quarantine"
AMOUNT_COLUMNS = [
    "total_eagf_income_support",
    "total_eafrd_income_support",
    "national_cofunding_amount",
]


def _is_placeholder(column, values):
    # trimmed/upper-cased membership; null -> False
    return F.coalesce(
        F.upper(F.trim(F.col(column))).isin([v.upper() for v in values]),
        F.lit(False),
    )


def _landing_stream(country):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "failOnNewColumns")
        .load(f"{LANDING_ROOT}/{country}")
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn(
            "quarantine_reason",
            F.when(_is_placeholder("beneficiary", BAD_BENEFICIARIES), F.lit("placeholder_beneficiary"))
            .when(_is_placeholder("intervention_code", BAD_INTERVENTION_CODES), F.lit("placeholder_intervention_code")),
        )
    )


dp.create_streaming_table(
    name=QUARANTINE_TABLE,
    comment="rows rejected at silver ingestion (placeholder beneficiary/intervention code), with reason + source file",
    table_properties={"pipelines.reset.allowed": "false"},
)


def _register_country(country):
    name = country.lower()

    @dp.table(
        name=f"{name}_cap_subsidies",
        comment=f"{country} CAP payments, auto loader from landing; placeholder rows -> silver_quarantine",
        cluster_by=["year"],
        table_properties={"pipelines.reset.allowed": "false"},
    )
    def clean():
        return _landing_stream(country).where(F.col("quarantine_reason").isNull()).drop("quarantine_reason")

    @dp.append_flow(target=QUARANTINE_TABLE, name=f"quarantine_{name}")
    def quarantine():
        return _landing_stream(country).where(F.col("quarantine_reason").isNotNull()).select(
            F.lit(country).alias("country"),
            F.col("year"),
            F.col("municipality"),
            F.col("beneficiary"),
            F.col("intervention_code"),
            *[F.col(c).cast("decimal(18,3)").alias(c) for c in AMOUNT_COLUMNS],
            F.col("quarantine_reason"),
            F.col("_source_file"),
            F.col("_ingested_at"),
        )


for _c in COUNTRIES:
    _register_country(_c)