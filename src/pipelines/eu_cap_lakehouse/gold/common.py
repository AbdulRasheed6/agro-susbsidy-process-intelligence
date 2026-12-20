"""
Shared Silver -> Gold helpers for the EU CAP Subsidy Gold pipeline.
"""
from pyspark.sql import functions as F
from country_mappings import DATASET_REGISTRY
from intervention_registry import EU_INTERVENTION_REGISTRY

BAD_INTERVENTION_CODES = ["22400 - Monzón", "UNKNOWN", "N/A"]
BAD_BENEFICIARIES = [
    "N/A",
    "UNKNOWN",
    "prepare and implement Operational Group operations of the European Innovation Partnership for agricultural productivity and sustainability;",
] 

SILVER_CATALOG="eu_cap_subsidy"
SILVER_SCHEMA="silver"

AMOUNT_COLUMNS= [
   "total_eagf_income_support",
   "total_eafrd_income_support",
   "national_cofunding_amount",
]

CANONICAL_CODES= list(EU_INTERVENTION_REGISTRY)

SPAIN_CODE_PREFIX= r"^([A-Z]{1,3}\.[0-9]+[a-z]?)(?:\s|$)"


def normalise_country(col):
   """ 'Spain' -> 'SPAIN'"""
   return F.upper(F.trim(col))

def normalise_beneficiary_name(col):
   """Uppercase , trim collapse internal whitespace: the benficiary identity"""
   return F.upper(F.trim(F.regexp_replace(col, r"\s+", " ")))


## Deterministic keys
def scheme_key_expr(canonical_code):
   return F.abs(F.xxhash64(canonical_code))

def beneficiary_key_expr(country, beneficiary_name):
   return F.abs(F.xxhash64(country, beneficiary_name))

def fact_key_expr(beneficiary_key, scheme_key, country, municiaplity, year):
   return F.abs(F.xxhash64(beneficiary_key, scheme_key, country, municiaplity, year))


def resolve_canonical_code(df, country,mapping):
   code_col= F.col("intervention_code")
   if country=="SPAIN":
      code_col= F.regexp_extract(code_col, SPAIN_CODE_PREFIX, 1)
   passthrough= F.when(code_col.isin(CANONICAL_CODES), code_col).otherwise(code_col)
   mapping_expr= F.create_map([F.lit(x) for kv in mapping.items() for x in kv])

   return df.withColumn(
      "canonical_intervention_code",
      F.when(passthrough.isin(CANONICAL_CODES), passthrough)
      .otherwise(mapping_expr.getItem(passthrough))
   )
      

def silver_table_name(dataset_id):
   """Per-country silver streaming table (holds all years for that country)."""
   return f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{DATASET_REGISTRY[dataset_id]['country'].lower()}_cap_subsidies"

def silver_flow_name(dataset_id):
   """Pipeline -internal name of the per-dataset private MV"""
   return f"silver__{dataset_id.lower()}"

def dataset_frame(spark, dataset_id):
   """
   Read one silver dataset , normalise identities , resolve the canonical code
   """
   cfg= DATASET_REGISTRY[dataset_id]
   df= spark.read.table(silver_table_name(dataset_id)).where(F.col("year").cast("int") == F.lit(cfg["year"])
   )
   df= resolve_canonical_code(df, cfg["country"], cfg["mapping"])
   
   return df.select(
      F.lit(dataset_id).alias("dataset_id"),
      normalise_country(F.col("country")).alias("country"),
      F.col("year").cast("int").alias("year"),
      F.col("municipality"),
      normalise_beneficiary_name(F.col("beneficiary")).alias("beneficiary_name"),
      F.col("intervention_code"),
      F.col("canonical_intervention_code"),
      *[F.col(c).cast("decimal(18,3)").alias(c) for c in AMOUNT_COLUMNS],

   )

def quarantine_reason_expr():
   """Row-level reason a silver row is excluded from gold fact , else null"""
   return (
      F.when(
         F.col("canonical_intervention_code").isNull()
         | ~F.col("canonical_intervention_code").isin(CANONICAL_CODES),
         F.lit("unmappable_intervention_code"),
      )
   )
      
def placeholder_rows_expr():
   """
   True for a row that carries a placeholder beneficiary or intervention_code
   """

   return F.coalesce(
      F.upper(F.trim(F.col("beneficiary_name"))).isin([b.upper() for b in BAD_BENEFICIARIES])
      | F.upper(F.trim(F.col("intervention_code"))).isin([c.upper() for c in BAD_INTERVENTION_CODES]),
      F.lit(False)
   )
   