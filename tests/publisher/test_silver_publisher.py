import subprocess
import pytest
from src.pipelines.publishing import silver_publisher as sp
from tests.publisher.fakes import FakeCLI, FakeMinIO

VOLUME= "/Volumes/eu_cap_subsidy/silver/silver_landing"
DEST= f"{VOLUME}/IRELAND/2023_SILVER"

SILVER_FILES = {
    "IRELAND/2023_SILVER/part-0000.snappy.parquet": b"a" *120,
    "IRELAND/2023_SILVER/part-0001.snappy.parquet": b"b" * 80,
    "IRELAND/2023_SILVER/_SUCCESS": b""
}

def make_publisher(minio=None, cli=None, profile=""):
    cli =cli or FakeCLI(VOLUME)
    minio= minio or FakeMinIO(SILVER_FILES)
    publisher= sp.SilverPublisher(
        minio_client=minio, bucket="silver", volume_path=VOLUME, profile=profile, run=cli
    )
    return publisher, cli

def test_parse_dataset_id_accepts_known_countries():
    assert sp.parse_dataset_id("IRELAND_2023") == ("IRELAND", 2023)
    assert sp.parse_dataset_id("SPAIN_2024") == ("SPAIN", 2024)

@pytest.mark.parametrize("bad", ["FRANCE_2023", "ireland_2023", "IRELAND_23", "IRELAND2023", ""])
def test_parse_dataset_id_rejects_unknown_countries(bad):
    with pytest.raises(ValueError):
        sp.parse_dataset_id(bad)

def test_parse_folder_matches_minio_and_landing_layout():
    assert sp.dataset_folder("IRELAND_2023")=="2023_SILVER"

#MinIO discovery

def test_find_objects_uses_country_and_year_folder():
    publisher, _ = make_publisher()

    prefix, objects=publisher.find_objects("IRELAND_2023")
    assert prefix== "IRELAND/2023_SILVER/"
    assert [o.object_name for o in objects] == [
        "IRELAND/2023_SILVER/part-0000.snappy.parquet",
        "IRELAND/2023_SILVER/part-0001.snappy.parquet",
    ]

def test_find_objects_raises_when_dataset_missing():
    publisher, _ = make_publisher()

    with pytest.raises(FileNotFoundError):
        publisher.find_objects("SPAIN_2024")

def test_base_prefix_has_no_leading_slash():
    minio= FakeMinIO({"silver/IRELAND/2023_SILVER/p.parquet": b"x"})
    publisher= sp.SilverPublisher(
        minio_client=minio, bucket="b", volume_path=VOLUME, base_prefix="/silver/", run=FakeCLI(VOLUME)
    )
    prefix, _ = publisher.find_objects("IRELAND_2023")
    assert prefix == "silver/IRELAND/2023_SILVER/"


# publishing
def test_publish_uploads_every_file_and_creates_the_dataset_folder():
    publisher, cli = make_publisher()
    destination= publisher.publish_dataset("IRELAND_2023")
    assert destination== f"dbfs:{DEST}"
    assert cli.files == {
        f"{DEST}/part-0000.snappy.parquet": 120,
        f"{DEST}/part-0001.snappy.parquet": 80,
    }

def test_publish_never_calls_a_pipeline_or_job_command():
    publisher, cli = make_publisher()
    publisher.publish_dataset("IRELAND_2023")
    forbidden = {"pipelines", "jobs", "bundle", "runs"}
    for command in cli.calls:
        assert command[1] not in forbidden, command

def test_refuses_a_non_empty_destination():
    publisher, cli = make_publisher()
    publisher.publish_dataset("IRELAND_2023")
    with pytest.raises(RuntimeError, match="already contains 2 files"):
        publisher.publish_dataset("IRELAND_2023")

def test_force_repairs_a_partial_upload():
    cli= FakeCLI(VOLUME)
    cli.dirs.update({f"{VOLUME}/IRELAND", DEST})
    cli.files[f"{DEST}/part-0000.snappy.parquet"]= 5
    publisher, _= make_publisher(cli=cli)
    publisher.publish_dataset("IRELAND_2023", force=True)
    assert cli.files[f"{DEST}/part-0000.snappy.parquet"]== 120
    assert cli.files[f"{DEST}/part-0001.snappy.parquet"]== 80

def test_detects_a_corupted_upload():
    cli= FakeCLI(VOLUME)
    cli.size_shift=1
    publisher, _ = make_publisher(cli=cli)
    with pytest.raises(RuntimeError, match="verification failed"):
        publisher.publish_dataset("IRELAND_2023")

def test_cli_failure_surfaces_the_error_text():
    cli= FakeCLI(VOLUME)
    cli.fail_on= ("fs", "cp")
    publisher, _ = make_publisher(cli=cli)
    with pytest.raises(RuntimeError, match="simulated failure"):
        publisher.publish_dataset("IRELAND_2023")

def test_nested_parquet_paths_are_rejected():
    minio = FakeMinIO({"IRELAND/2023_SILVER/sub/p.parquet": b"x"})
    publisher, _= make_publisher(minio=minio)
    with pytest.raises(RuntimeError, match="Nested Parquet"):
        publisher.publish_dataset("IRELAND_2023")


# Databricks profile handling

def test_profile_flag_is_sent_when_a_profile_is_set():
    publisher, cli= make_publisher(profile="my-profile")
    publisher.publish_dataset("IRELAND_2023")
    assert all ("--profile" in c and c[c.index("--profile")+1]== "my-profile" for c in cli.calls)

def test_profile_flag_is_not_sent_when_no_profile_is_set():
    publisher, cli= make_publisher(profile="")
    publisher.publish_dataset("IRELAND_2023")
    assert all("--profile" not in c for c in cli.calls)

# helpers
def test_compare_listing_reports_missing_extra_and_size_mismatch():
    problems= sp.compare_listing({"a":1, "b":2}, {"a":9, "c":3})
    assert any("Size mismatch for a" in p for p in problems)
    assert any("Missing in Databricks: b" in p for p in problems)
    assert any("Unexpected file in Databricks: c" in p for p in problems)

def test_parse_cli_listing_handles_list_and_wrapped_dict():
    assert sp.SilverPublisher._parse_cli_listing('[{"name": "x"}]') == [{"name": "x"}]
    assert sp.SilverPublisher._parse_cli_listing('{"files": [{"name": "x"}]}')== [{"name": "x"}]
    with pytest.raises(RuntimeError):
        sp.SilverPublisher._parse_cli_listing("not json")

def test_called_process_error_type_is_what_the_fake_raises():
    cli= FakeCLI(VOLUME)
    with pytest.raises(subprocess.CalledProcessError):
        cli(["databricks", "fs", "ls", "dbfs:/missing", "-1", "--output", "json"])

