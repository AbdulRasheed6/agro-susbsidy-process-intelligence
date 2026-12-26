"""
Least-priviledge check for the staged MinIO users
Each stage runs the real config moudle  with its own env/.env.<stage> file
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest
ROOT= Path(__file__).resolve().parents[2]
PROBE= ROOT / "tests" / "integration" / "stage_probe.py"
KEY ="probe.txt"

pytestmark= pytest.mark.skipif(
    os.environ.get("RUN_MINIO_INTEGRATION") !="1",
    reason="needs a running MinIO with staged users; set RUN_MINIO_INTEGRATION=1",
)

ALLOWED= [
    ("ingestion", "put", "temp"),
    ("ingestion", "put", "bronze"),
    ("ingestion", "get", "bronze"),
    ("transform", "get", "temp"),
    ("transform", "get", "bronze"),
    ("transform", "get", "silver"),
    ("transform" , "put", "temp"),
    ("transform", "put", "silver"),
    ("publisher", "list", "silver"),
    ("publisher", "get", "silver"),
    ("analytics", "list", "silver"),
    ("analytics", "get", "silver"),
    ("analytics", "get", "gold")
]

DENIED = [
    ("ingestion", "put", "silver"),
    ("ingestion", "get", "silver"),
    ("ingestion", "put", "gold"),
    ("transform", "put", "bronze"),
    ("transform", "put", "gold"),
    ("publisher", "put", "silver"),
    ("publisher", "put", "temp"),
    ("publisher", "list", "bronze"),
    ("publisher", "get", "bronze"),
    ("publisher", "get", "temp"),
    ("analytics", "put", "silver"),
    ("analytics", "put", "temp"),
    ("analytics", "put", "gold")
    ("analytics", "list", "bronze"),
    ("analytics", "get", "bronze")
]