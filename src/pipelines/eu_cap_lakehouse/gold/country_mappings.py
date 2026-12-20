"""
Country/year dataset registry, built from crosswalk.py (one row per source label)
"""

from crosswalk import CROSSWALK_ROWS

DATASETS = {
    "IRELAND_2023" : ("IRELAND", "2023"),
    "IRELAND_2024": ("IRELAND", "2024"),
    "SPAIN_2023": ("SPAIN", "2023"),
    "SPAIN_2024": ("SPAIN", "2024"),
    "GERMANY_2023": ("GERMANY", "2023"),
    "GERMANY_2024": ("GERMANY", "2024"),
}


DATASET_REGISTRY= {
    dataset_id: {
        "country": country,
        "year": year,
        "mapping":{}
    }
    for dataset_id, (country, year) in DATASETS.items()
}  

for _dataset_id, _label, _code, _type, _note in CROSSWALK_ROWS:
   DATASET_REGISTRY[_dataset_id]["mapping"][_label] = _code