"""
One MinIO operation as the stage named in PIPELINE_STAGE, through the real src.utils.config and MinIOClient
"""

import io
import sys
from minio.error import S3Error
from src.utils.minio_clients import MinIOClient

if len(sys.argv) != 4:
    raise SystemExit(f"Usage: python stage_probe.py <put|get|list> <bucket> <key>")

operation, bucket, key = sys.argv[1:4]
client = MinIOClient().client

try:
    if operation== "put":
        client.put_object(bucket, key, io.BytesIO(b"x"), 1)
    elif operation== "get":
        response=client.get_object(bucket, key)
        response.read()
        response.close()
        response.release_conn()
    elif operation== "list":
        list(client.list_objects(bucket, recursive=True))
    else:
        raise SystemExit(f"Unknown operation {operation}")
    print("OK")
except S3Error as err:
    raise Exception(f"DENIED: {err.code}")