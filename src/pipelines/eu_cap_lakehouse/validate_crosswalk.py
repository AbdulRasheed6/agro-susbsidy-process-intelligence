"""Static checks for crosswalk.py and the registry."""

import sys
from collections import Counter
from pathlib import Path

ALLOWED_TYPES = {"passthrough", "label", "unspecified", "legacy_alias"}

sys.path.insert(0, str(Path(__file__).resolve().parent / "gold"))

from country_mappings import DATASETS
from crosswalk import CROSSWALK_ROWS
from intervention_registry import EU_INTERVENTION_REGISTRY

def validate():
    errors = []
    for i, row in enumerate(CROSSWALK_ROWS):
        if len(row) != 5:
            errors.append(f"row {i}: expected 5 fields, got {len(row)}: {row!r}")
            continue
        dataset_id, label, code, mtype, _note = row
        if dataset_id not in DATASETS:
            errors.append(f"row {i}: unknown dataset_id {dataset_id!r}")
        if code not in EU_INTERVENTION_REGISTRY:
            errors.append(f"row {i}: {dataset_id} {label!r} -> {code!r} is not in the registry")
        if mtype not in ALLOWED_TYPES:
            errors.append(f"row {i}: {dataset_id} {label!r} has unknown mapping_type {mtype}")
        if mtype == "passthrough" and label != code:
            errors.append(f"row {i}: {dataset_id} {label!r} is 'passthrough' but maps to {code!r}")
        if mtype == "unspecified" and code != "DP_UNSPECIFIED":
            errors.append(f"row {i}: {dataset_id} {label!r} is 'unspecified' but maps to {code!r}")
    keys = Counter((r[0], r[1]) for r in CROSSWALK_ROWS if len(r) == 5)
    for (dataset_id, label), n in keys.items():
        if n > 1:
            errors.append(f"duplicate key x{n}: {dataset_id} {label!r}")
    for code, cfg in EU_INTERVENTION_REGISTRY.items():
        target = cfg.get("replaced_by")
        if target is None:
            continue
        if target == code:
            errors.append(f"registry: {code} is replaced_by itself")
        elif target not in EU_INTERVENTION_REGISTRY:
            errors.append(f"registry: {code} replaced_by unknown code {target!r}")
        else:
            new = EU_INTERVENTION_REGISTRY[target]
            if "replaced_by" in new:
                errors.append(f"registry: {code} -> {target} chain: {target} is itself legacy")
            for field in ("level_1", "level_2"):
                if cfg[field] != new[field]:
                    errors.append(f"registry: {code} {field} {cfg[field]!r} differs from {target} {new[field]!r}")
    covered = {r[0] for r in CROSSWALK_ROWS if len(r) == 5}
    for dataset_id in DATASETS:
        if dataset_id not in covered:
            errors.append(f"dataset {dataset_id} has no crosswalk rows")
    return errors


if __name__ == "__main__":
    problems = validate()
    for p in problems:
        print("FAIL:", p)
    print(f"{len(CROSSWALK_ROWS)} rows, {len(problems)} problem(s)")
    sys.exit(1 if problems else 0)
