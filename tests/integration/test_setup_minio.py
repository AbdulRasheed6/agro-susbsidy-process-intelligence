"""
Runs scripts/setup_minio.py against a real MinIO and checks buckets
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT= Path(__file__).resolve().parents[2]
EXPECTED_BUCKETS= {"temp", "bronze", "silver", "gold"}

pytestmark= [
    pytest.mark.skipif(
        os.environ.get("RUN_MINIO_INTEGRATION") != "1",
        reason="needs a running MinIO; set RUN_MINIO_INTEGRATION=1",
    ),
    pytest.mark.skipif(
        not os.environ.get("MINIO_ENDPOINT"),
        reason="needs MINIO_ENDPOINT / MINIO_ROOT_USER / MINIO_ROOT_PASSWORD from env/.env.admin",
    ),
]

def run_setup():
    env= {**os.environ, "PIPELINE_STAGE": "admin", "PYTHONPATH": str(ROOT)}
    return subprocess.run(
        [sys.executable, "scripts/setup_minio.py"],
        cwd=ROOT, env=env, capture_output=True, text=True,
    )

def test_setup_creates_all_buckets_and_can_be_repeated():
    from minio import Minio
    first= run_setup()
    assert first.returncode==0, first.stdout +first.stderr
    second= run_setup()
    assert second.returncode==0, second.stdout +second.stderr
    client= Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=os.environ.get("MINIO_SECURE", "false").lower() == "true",
    )
    existing= {bucket.name for bucket in client.list_buckets()}
    assert EXPECTED_BUCKETS<=existing