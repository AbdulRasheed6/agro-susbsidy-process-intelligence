from pyspark import pipelines as dp
from pyspark.sql import functions as F
from common import beneficiary_key_expr

@dp.materialized_view(
    name="eu_cap_subsidy.gold.dim_beneficiary",
    comment="Distinct beneficiaries(normalised country + normalised names) observed in silver. Placeholder names and intervention codes excluded",
    cluster_by=["country"],
)
@dp.expect_all_or_fail(
    {
        "beneficiary_key present": "beneficiary_key IS NOT NULL",
        "country in scope": "country IN ('SPAIN', 'GERMANY', 'IRELAND')",
        "beneficiary name present": "beneficiary_name IS NOT NULL AND TRIM(beneficiary_name) != ''",
    
    }
)

def dim_beneficiary():
    return (
       spark.read.table("silver_unified")
       .where(
           F.col("beneficiary_name").isNotNull()
           &
           (F.trim(F.col("beneficiary_name")) !="")
       )
       .select("country", "beneficiary_name")
       .distinct()
       .withColumn("beneficiary_key", beneficiary_key_expr(F.col("country"), F.col("beneficiary_name")))
       .select("beneficiary_key", "beneficiary_name", "country")
    )
       