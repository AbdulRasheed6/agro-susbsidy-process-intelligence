import json
import os
import hashlib
import tempfile
from datetime import datetime, timezone
from src.utils.logger import get_logger
from src.utils.minio_clients import MinIOClient
from src.utils.config import MINIO_RAW_BUCKET, MINIO_GOLD_BUCKET
from typing import Any, Dict, Optional
from minio.error import S3Error
from enum import Enum
from dataclasses import dataclass
from typing import Dict, Optional
from delta.tables import DeltaTable

from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType
from pyspark.sql.utils import AnalysisException
import pyspark.sql.functions as F

logger = get_logger(__name__)

class DatasetProcessingStatus(str, Enum):
    SUCCESS= "SUCCESS"
    FAILED= "FAILED"

@dataclass(frozen=True)
class DatasetState:
    dataset_id: str
    country: str
    year: int
    fingerprint: str
    status: str
    gold_rows_produced: Optional[int]
    updated_at: str 

class SilverToGoldDatasetMetadataManager:
    METADATA_SCHEMA= StructType([
        StructField("dataset_id", StringType(), False),
        StructField("country", StringType(), False),
        StructField("year", IntegerType(), False),
        StructField("fingerprint", StringType(), False),
        StructField("status", StringType(), False),
        StructField("gold_rows_produced", LongType(), True),
        StructField("updated_at", StringType(), False),
        
    ])

    def __init__(self, spark, table_path: Optional[str]=None):
        

        self.spark= spark
        self.table_path= table_path or (
            f"s3a://{MINIO_GOLD_BUCKET}/gold_metadata/dataset_state"
        )
        self._ensure_table_exist() 
   

    
    def _ensure_table_exist(self) -> None:
         
        
        if DeltaTable.isDeltaTable(self.spark, self.table_path):
            return
        logger.info("Initialising gold metadata Delta store: %s",self.table_path) 

        
        try:
        # Use DeltaTable.createIfNotExists() to safely bootstrap the transaction log and schema
            (
                DeltaTable.createIfNotExists(self.spark)
                .location(self.table_path)
                .addColumn("dataset_id", "string")
                .addColumn("country", "string")
                .addColumn("year", "int")
                .addColumn("fingerprint", "string")
                .addColumn("status", "string")
                .addColumn("gold_rows_produced", "long")
                .addColumn("updated_at", "string")
                .execute()        
            )
            
        except AnalysisException as e:
            if not DeltaTable.isDeltaTable(self.spark, self.table_path):
                raise RuntimeError(
                    f"Failed to initialize Delta table at {self.table_path}. "
                    f"Ensure the path does not contain conflicting non-Delta files."
                ) from e
        
        self.spark.catalog.clearCache()
    
    
    def get_all_country_states(self, country:str) -> Dict[str, DatasetState]:

        self._ensure_table_exist()

        country_upper= country.upper()

        df= (
            self.spark
            .read
            .format("delta")
            .load(self.table_path)
            .filter(
                F.col("country") == country_upper
            )
        )
        return {
            row.dataset_id: DatasetState(
                dataset_id= row.dataset_id,
                country=row.country,
                year=row.year,
                fingerprint=row.fingerprint,
                status= row.status,
                gold_rows_produced= row.gold_rows_produced,
                updated_at= row.updated_at

            )
            for row in df.collect()
        }


    def update_dataset_state(
        self, 
        dataset_id:str, 
        country:str, 
        year:int, 
        fingerprint:str,
        status: DatasetProcessingStatus, 
        gold_rows_produced: Optional[int]= None) -> None:

        
        updated_at= datetime.now(timezone.utc).isoformat()

        dataset_id_upper= dataset_id.upper()
        country_upper= country.upper()

        updates_df= self.spark.createDataFrame(
            [
                (
                    dataset_id_upper,
                    country_upper,
                    year,
                    fingerprint,
                    status.value,
                    gold_rows_produced,
                    updated_at,
                )
            ],
            self.METADATA_SCHEMA,
        )

        delta_table= (
            DeltaTable.forPath(
                self.spark,
                self.table_path
            )
        )

        (
            delta_table
            .alias("target")
            .merge(
                updates_df.alias("source"),
                "target.dataset_id= source.dataset_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
         
         


class MetadataManager:
    """
    Metadata manager for idempotent ingestion.
    Tracks: processed datasets, file hashes, timestamps, upload counts, and status.

    metadata structure:
    temp/
    |__  _metadata /
         |
         |----- LANDING/
         |       |-----SPAIN.json
         |      |-----GERMANY.json
         |       |------IRELAND.json
         |
         |------ BRONZE/
                 |-----


     {
        "SPAIN_2023":{
            "dataset_id": "SPAIN_2023",
            "country": "SPAIN",
            "year": "2023",
            "stage": "SILVER",
            "status": "completed",
            .....
            },
            "SPAIN_2024":{
            .....
            }
     }
    """

    def __init__(self):
        self.minio = MinIOClient()
        
          


    def dataset_key(self, country:str, stage:str) -> str:
        
        return f"{stage.upper()}/{country.upper()}"


    def metadata_object_name(self, country:str, stage:str) -> str:
        """Builds the S3 path: _metadata/LANDING/SPAIN.json"""
        
        key = self.dataset_key(country, stage) # ex (SPAIN, LANDING)
        
        return f"_metadata/{key}.json" 


    def load(self, country:str, stage: str ) -> dict:
        """Loads metadata JSON from MinIO. If missing or fails, returns empty dict."""
        
        METADATA_OBJECT = self.metadata_object_name(country, stage)
        temp_path = None
        
        try:
            
            fd, temp_path = tempfile.mkstemp(suffix=".json")
            os.close(fd) 

            self.minio.download_file(
                bucket_name=MINIO_RAW_BUCKET,
                object_name=METADATA_OBJECT,
                file_path=temp_path
            )
            
            with open(temp_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            logger.debug(f"Metadata loaded successfully for {METADATA_OBJECT}")
            return data
        except S3Error as e:
            if e.code in(
                "NoSuchKey",
                "NoSuchObject",
                "NoSuchBucket"
            ):
            
               logger.info(f"No metadata found for {country.upper()}/{stage.upper()} ")
               return {}
            logger.error(f"Failed to load Metadata {METADATA_OBJECT}")
            raise
        finally:
            if temp_path and os.path.exists(temp_path):
                os.remove(temp_path)

    def save(self, country:str, stage: str, metadata: dict):
        
        METADATA_OBJECT = self.metadata_object_name(country, stage)
        temp_path = None
        
        try:
            
            with tempfile.NamedTemporaryFile(
                mode="w",
                suffix=".json",
                delete=False,
                encoding="utf-8"
            ) as tmp:
                json.dump(metadata, tmp, indent=2)
                temp_path = tmp.name

            self.minio.upload_file(
                bucket_name=MINIO_RAW_BUCKET,
                object_name=METADATA_OBJECT,
                file_path=temp_path
            )
            logger.debug(f"Metadata saved successfully: {METADATA_OBJECT}")

        finally:
            if temp_path and os.path.exists(temp_path):
                os.remove(temp_path)

    def compute_fingerprint(self, file_path: str) -> str:
        """Computes MD5 hash of file in chunks to handle large datasets efficiently."""
        hasher = hashlib.md5()
        with open(file_path, "rb") as f:
            while chunk := f.read(8192):
                hasher.update(chunk)
        return hasher.hexdigest()


    def is_processed(self, country:str, stage:str, dataset_id: str,  fingerprint: Optional[str]= None) -> bool:
        """
        Checks if a dataset with the matching hash has already been completed.
        """
        metadata = self.get_record(country, stage, dataset_id)
        if not metadata or metadata.get("status") == "processed":
            return False
        
        
        if fingerprint is not None:
            recorded_fingerprint= metadata.get("hash")
            if recorded_fingerprint != fingerprint:
                logger.info(
                    f"[{country}][{stage}][{dataset_id}] Fingerprint mismatch"
                    f"(old: {recorded_fingerprint},  new: {fingerprint}). Re-running stage"
                )
                return False
            return True
        


    def mark_processed(self, stage:str, dataset_id: str,  fingerprint: Optional[str]= None, metadata: Optional[Dict[str, Any]]=None):
        """
        Records a successful ingestion event.
        Updates metadata after a sucessful pipeline stage
        """
        country, year = dataset_id.split("_")

        records= self.load(country, stage)
        record= records.get(dataset_id, {})

        record.setdefault(
            "created_at", datetime.now(timezone.utc).isoformat()
        )
        record["updated_at"]= datetime.now(timezone.utc).isoformat()

        #Build new record
        record["dataset_id"]= dataset_id
        record["country"]= country.upper()
        record["year"]= year
        record["stage"]= stage.upper()
        record["status"]= "processed"
        record["fingerprint"]= fingerprint
        
        record["metadata"]= metadata or {}
        records[dataset_id]= record

        self.save(country, stage, records)
        logger.info(f"Marked processed: {dataset_id.upper()} as processed"
          f" for {stage.upper()}")


    def mark_failed(self, stage: str, dataset_id: str,  reason: str, metadata: Optional[Dict[str, Any]]=None):
        """Records a failure for debugging and visibility."""
        country,year= dataset_id.split("_")

        records= self.load(country, stage)
        record= records.get(dataset_id, {})
        record.setdefault(
            "created_at", datetime.now(timezone.utc).isoformat()
        )
        record["updated_at"]= datetime.now(timezone.utc).isoformat()


        record["dataset_id"]= dataset_id
        record["country"]= country
        record["year"]= year
        record["stage"]= stage
        record["status"]= "failed"
        record["reason"]= reason

        record["metadata"]= metadata or {}
        records[dataset_id]= record
        
        self.save(country, stage, records)
        logger.warning(f"Marked failed: {country.upper()} {dataset_id.upper()}")

    def get_record(self, country:str, stage: str, dataset_id: str) -> dict:
        """
        Retrieve metadata record for a dataset.
        """

        metadata= self.load(country, stage)
        return metadata.get(
            dataset_id,
            {}
        )


    def list_all(self) -> list:
        
        return self.minio.list_object_names(
            bucket_name=MINIO_RAW_BUCKET,
            prefix="_metadata/"
        )