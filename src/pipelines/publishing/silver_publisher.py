
"""
Silver publisher:
MinIO Silver Parquet -> Databricks Unity Catalog Volume.

Responsibilities:
- Discover one completed country-year dataset in MinIO.
- Download its Parquet files using the existing MinIOClient.
- Upload files, one by one, using the Databricks CLI.
- Verify uploaded filenames and sizes.

This module NEVER starts a Databricks pipeline or job.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import tempfile

from pathlib import Path, PurePosixPath

from src.utils.logger import get_logger

from src.utils.config import MINIO_SILVER_BUCKET

from src.utils.minio_clients import MinIOClient


logger = get_logger(__name__)

COUNTRIES= {"SPAIN", "IRELAND", "GERMANY"}

DATASET_PATTERN = re.compile(r"^([A-Z]+)_(\d{4})$")




def parse_dataset_id(dataset_id: str):
    """Validate and extract country and year."""

    match = DATASET_PATTERN.fullmatch(dataset_id)

    if not match or match.group(1) not in COUNTRIES:
        raise ValueError(
            f"Invalid dataset_id: {dataset_id!r}. "
            f"Expected COUNTRY_YYYY; countries: {sorted(COUNTRIES)}"
        )

    return match.group(1), int(match.group(2))

def dataset_folder(dataset_id: str) -> str:
    """Folder name used in MinIO and in the landing Volume.
    IRELAND_2023 -> 2023_SILVER"""
    _, year = parse_dataset_id(dataset_id)
    return f"{year}_SILVER"


def compare_listing(expected: dict, actual: dict):
    """
    Compare {relative_file_name: file_size} dictionaries.
    Returns human-readable differences.
    """

    problems = []

    for name, expected_size in expected.items():
        if name not in actual:
            problems.append(f"Missing in Databricks: {name}")
        elif actual[name] != expected_size:
            problems.append(
                f"Size mismatch for {name}: "
                f"MinIO={expected_size}, Databricks={actual[name]}"
            )

    for name in actual.keys() - expected.keys():
        problems.append(f"Unexpected file in Databricks: {name}")

    return problems


class SilverPublisher:

    def __init__(
        self,
        minio_client: MinIOClient,
        bucket: str,
        volume_path: str,
        base_prefix: str = "",
        profile: str = "cap-dev",
        run=subprocess.run,
    ):
        self.minio = minio_client
        self.bucket = bucket
        self.base_prefix = (base_prefix or "").strip("/")
        self.volume_path = volume_path.rstrip("/")
        self.profile = profile
        self._run = run


    # MINIO DISCOVERY

    def _prefix(self, *parts):
        """Join non-empty parts into 'a/b/' (never a leading slash)."""
        return "/".join(p for p in (self.base_prefix, *parts) if p) + "/"

    def _list_objects(self, prefix: str):
        return list(
            self.minio.list_objects(
                bucket_name=self.bucket,
                prefix=prefix,
                recursive=True,
            )
        )

    def find_objects(self, dataset_id: str):

        country, _ = parse_dataset_id(dataset_id)

        prefix = self._prefix(country, dataset_folder(dataset_id))

        parquet_files = [
            obj for obj in self._list_objects(prefix)
            if (
                not getattr(obj, "is_dir", False)
                and obj.object_name.lower().endswith(".parquet")
                and obj.size is not None
                and obj.size > 0
            )
        ]

        if not parquet_files:
            raise FileNotFoundError(
                f"No non-empty Parquet files found for {dataset_id} "
                f"under {prefix!r} in bucket {self.bucket!r}"
            )

        logger.info(
            "%s: found %d Parquet files under %s",
            dataset_id,
            len(parquet_files),
            prefix,
        )

        return prefix, parquet_files

    # DATABRICKS CLI
    

    def _cli(self, *args, capture=True):

        command = ["databricks", *args] 
        if self.profile:
          command +=["--profile", self.profile]

        try:
            return self._run(
                command,
                check=True,
                capture_output=capture,
                text=True,
            )
        except subprocess.CalledProcessError as exc:
            stderr = (exc.stderr or "").strip()
            stdout = (exc.stdout or "").strip() if capture else ""
            logger.error(
                "Databricks CLI failed (exit %s): %s | stderr: %s",
                exc.returncode,
                " ".join(args),
                stderr or "<none captured>",
            )
            raise RuntimeError(
                f"Databricks CLI command failed (exit {exc.returncode}): "
                f"databricks {' '.join(args)}\n"
                f"{stderr or stdout or '<no output captured>'}"
            ) from exc

    @staticmethod
    def _parse_cli_listing(stdout: str):
        """
        Parse Databricks CLI JSON output.


        """

        try:
            payload = json.loads(stdout or "[]")
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                "Could not parse Databricks fs ls JSON output"
            ) from exc

        if isinstance(payload, dict):
            payload = payload.get(
                "files",
                payload.get("contents", payload.get("items", [])),
            )

        if not isinstance(payload, list):
            raise RuntimeError("Unexpected Databricks listing structure")

        return payload

    def _list_remote_directory(self, directory: str):

        result = self._cli(
            "fs", "ls", directory, "-l", "--output", "json",
        )

        return self._parse_cli_listing(result.stdout)

    @staticmethod
    def _is_directory(item):
        return (
            item.get("is_directory") is True
            or item.get("is_dir") is True
            or item.get("type") == "DIRECTORY"
            or str(item.get("path", "")).endswith("/")
        )

    def _remote_listing(self, destination: str):
        """
        Return {filename: size} for files directly in destination.

        First inspect the parent directory, so authentication or permission
        failures are not mistaken for an empty destination.
        """

        parent = str(PurePosixPath(destination).parent)
        directory_name = PurePosixPath(destination).name

        dataset_directory_exists = False

        for item in self._list_remote_directory(parent):
            name = item.get("name") or item.get("path", "")
            name = str(name).rstrip("/").split("/")[-1]

            if name == directory_name and self._is_directory(item):
                dataset_directory_exists = True
                break

        if not dataset_directory_exists:
            return {}

        actual = {}

        for item in self._list_remote_directory(destination):

            name = item.get("name")

            if not name:
                name = str(item.get("path", "")).rstrip("/").split("/")[-1]

            if self._is_directory(item):
                raise RuntimeError(
                    "Unexpected nested directory in dataset destination: "
                    f"{name}. This publisher expects flat Parquet files."
                )

            if "size" not in item:
                raise RuntimeError(
                    f"Databricks CLI did not return file size for {name}"
                )

            actual[name] = int(item["size"])

        return actual

    
    # PUBLISH DATASET


    def publish_dataset(self, dataset_id: str, force: bool = False):

        country, _ = parse_dataset_id(dataset_id)

        destination = f"dbfs:{self.volume_path}/{country}/{dataset_folder(dataset_id)}"
        logger.info("%s: publishing to %s", dataset_id, destination)

        # Create only the country-level parent directory.
        self._cli("fs", "mkdir", f"dbfs:{self.volume_path}/{country}")

        existing = self._remote_listing(destination)

        if existing and not force:
            raise RuntimeError(
                f"Destination already contains {len(existing)} files: "
                f"{destination}. Refusing to publish again. "
                "Use --force only to repair a failed or partial upload "
                "before any Silver run."
            )

        source_prefix, objects = self.find_objects(dataset_id)

        expected = {}

        staging = Path(
            tempfile.mkdtemp(prefix=f"silver_publish_{dataset_id}_")
        )


            # DOWNLOAD FROM MINIO

        try:
            for obj in objects:

                relative_key = obj.object_name[len(source_prefix):]
                relative_path = PurePosixPath(relative_key)

                if (
                    not relative_key
                    or relative_path.is_absolute()
                    or ".." in relative_path.parts
                ):
                    raise ValueError(
                        f"Unsafe MinIO object path: {obj.object_name}"
                    )

                # Current source convention is flat *.parquet.
                if len(relative_path.parts) != 1:
                    raise RuntimeError(
                        f"Nested Parquet path is not supported: {relative_key}"
                    )

                file_name = relative_path.name

                if file_name in expected:
                    raise RuntimeError(
                        f"Duplicate filename in source dataset: {file_name}"
                    )

                local_file = staging / file_name

                self.minio.download_file(
                    bucket_name=self.bucket,
                    object_name=obj.object_name,
                    file_path=str(local_file),
                )

                downloaded_size = local_file.stat().st_size

                if downloaded_size != obj.size:
                    raise IOError(
                        f"Download size mismatch for {obj.object_name}: "
                        f"MinIO={obj.size}, local={downloaded_size}"
                    )

                expected[file_name] = obj.size

            if not expected:
                raise RuntimeError(
                    f"No valid Parquet files staged for {dataset_id}"
                )

            logger.info(
                "%s: staged %d Parquet files", dataset_id, len(expected)
            )

          
            # UPLOAD TO DATABRICKS, ONE FILE AT A TIME
        
            self._cli("fs", "mkdir", destination)

            for file_name in sorted(expected):
                command = [
                    "fs",
                    "cp",
                    str(staging / file_name),
                    f"{destination}/{file_name}",
                ]

                if force:
                    command.append("--overwrite")

                self._cli(*command, capture=False)

            
            # VERIFY UPLOAD
    

            actual = self._remote_listing(destination)

            problems = compare_listing(expected, actual)

            if problems:
                raise RuntimeError(
                    "Databricks upload verification failed:\n"
                    + "\n".join(problems)
                )

            logger.info(
                "%s: %d Parquet files uploaded and verified at %s",
                dataset_id,
                len(expected),
                destination,
            )

            return destination

        finally:
            shutil.rmtree(staging, ignore_errors=True)



# ENTRY POINT


def main():

    parser = argparse.ArgumentParser(
        description="Publish one Silver dataset to Databricks."
    )

    parser.add_argument(
        "dataset_id",
        help="Dataset identifier, e.g. SPAIN_2024",
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help=(
            "Repair a failed or partial upload (overwrites same-named files). "
            "Auto Loader does not reprocess changed files, so this does not "
            "republish corrected data: use a new file name for that."
        ),
    )
    

    args = parser.parse_args()

        
    volume_path =os.environ.get("DATABRICKS_VOLUME_PATH")
    if not volume_path:
        raise SystemExit(
            "Set the landing Volume path with --volume-path or DATABRICKS_VOLUME_PATH."
        )

    publisher = SilverPublisher(
        minio_client=MinIOClient(),
        bucket=os.environ.get("MINIO_SILVER_BUCKET", "silver"),
        base_prefix=os.environ.get("MINIO_PREFIX", ""),
        volume_path=volume_path,
        profile=os.environ.get("DATABRICKS_PROFILE", ""),
    )
    
    publisher.publish_dataset(
        dataset_id=args.dataset_id,
        force=args.force,
    )


if __name__ == "__main__":
    main()