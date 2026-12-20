"""Private per-dataset silver flows + stateless union view
one private materialised view per dataset in the registry

New datasets are always enumerated explicitly in country_mappings.py.
so unmapped data can never enter Gold silently
"""

from pyspark import pipelines as dp
from common import DATASET_REGISTRY, dataset_frame, silver_flow_name, silver_table_name


def _register_silver_flow(dataset_id: str) -> None:
    @dp.materialized_view(
        name=silver_flow_name(dataset_id),
        private=True,
        comment=(
            f"Private normalised, code-resolved copy of {silver_table_name(dataset_id)}"
            f"({dataset_id}). Generated from DATASET_REGISTRY: add a dataset by adding"
            "its registry entry; existing flows are untouched"
        ),
    )
    def silver_flow():
        return dataset_frame(spark, dataset_id)
    
for _dataset_id in DATASET_REGISTRY:
    _register_silver_flow(_dataset_id)


@dp.temporary_view(
    name="silver_unified",
    comment=(
        "Stateless union of all silver flows views consumed by dim_beneficiary, "
        "fact_subsidy, fact_subsidy_quarantine and DQ checks; materialises no data of its own"
    )
)
def silver_unified():
    frames= [spark.read.table(silver_flow_name(_dataset_id)) for _dataset_id in DATASET_REGISTRY]
    out= frames[0]
    for frame in frames[1:]:
        out= out.unionByName(frame)
    return out