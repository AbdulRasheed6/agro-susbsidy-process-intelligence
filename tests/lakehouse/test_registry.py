"""
Registry and crosswalk guards
"""

import sys
from pathlib import Path

LAKEHOUSE= Path(__file__).resolve().parents[2] / "src" / "pipelines" / "eu_cap_lakehouse"
sys.path.insert(0, str(LAKEHOUSE))
sys.path.insert(0, str(LAKEHOUSE / "gold"))
from crosswalk import CROSSWALK_ROWS
from intervention_registry import EU_INTERVENTION_REGISTRY
from validate_crosswalk import  validate

REQUIRED_FIELDS= {"description", "level_1", "level_2", "is_agricultural_support"}

def test_crosswalk_and_registry_have_no_problems():
    assert validate() == []

def test_registry_size_is_unchanged():
    assert len(EU_INTERVENTION_REGISTRY) == 68

def test_crosswalk_size_is_unchanged():
    assert len(CROSSWALK_ROWS) == 231

def test_every_registry_has_the_required_fields():
    for code, cfg in EU_INTERVENTION_REGISTRY.items():
        missing= REQUIRED_FIELDS - (cfg.keys())
        assert not missing, f"{code} is missing {sorted(missing)}"


def test_agricultural_flag_is_a_real_boolean():
    for code, cfg in EU_INTERVENTION_REGISTRY.items():
        assert isinstance(cfg["is_agricultural_support"], bool), f"{code} is_agricultural_support is not a boolean"

def test_v3_is_not_flagged_as_agricultural_support():
    assert EU_INTERVENTION_REGISTRY["V.3"]["is_agricultural_support"] is False