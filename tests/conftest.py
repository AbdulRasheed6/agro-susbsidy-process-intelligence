import sys
import tempfile
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_config= types.ModuleType("src.utils.config")
_config.LOG_LEVEL= "INFO"
_config.LOG_FORMAT= "TEXT"
_config.LOG_DIR= Path(tempfile.mkdtemp(prefix="cap-test-logs-"))
_config.MINIO_ENDPOINT= "localhost:9000"
_config.MINIO_ACCESS_KEY= "test-key"
_config.MINIO_SECRET_KEY= "test-secret" # pragma: allowlist secret
_config.MINIO_SECURE= False
_config.MINIO_RAW_BUCKET="temp"   
_config.MINIO_BRONZE_BUCKET= "bronze"
_config.MINIO_SILVER_BUCKET= "silver"
_config.MINIO_GOLD_BUCKET= "gold"
sys.modules["src.utils.config"]= _config