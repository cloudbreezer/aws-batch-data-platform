"""Unit tests for the ELT pipeline."""

import shutil
import subprocess
from unittest.mock import Mock, call, patch

import pytest


class TestPipelineConfig:
    """Tests for pipeline configuration validation."""

    def test_usgs_earthquake_pipeline_config_loads(self, usgs_earthquake_pipeline_config):
        """Test that the sample pipeline config loads correctly."""
        assert usgs_earthquake_pipeline_config is not None
        assert "pipeline" in usgs_earthquake_pipeline_config
        assert usgs_earthquake_pipeline_config["pipeline"]["name"] == "usgs_earthquake_pipeline"

    def test_pipeline_has_required_sections(self, usgs_earthquake_pipeline_config):
        """Test that all required config sections exist."""
        required_sections = ["pipeline", "source", "destination", "transform", "data_quality"]
        for section in required_sections:
            assert section in usgs_earthquake_pipeline_config, f"Missing section: {section}"

    def test_source_config_has_pagination(self, usgs_earthquake_pipeline_config):
        """Test that source config includes pagination settings."""
        source = usgs_earthquake_pipeline_config["source"]
        assert "pagination" in source
        assert source["pagination"]["type"] in ["offset", "cursor", "page_token"]

    def test_destination_has_s3_and_glue(self, usgs_earthquake_pipeline_config):
        """Test that destination includes S3 and Glue config."""
        dest = usgs_earthquake_pipeline_config["destination"]
        assert "s3" in dest
        assert "glue" in dest
        assert "athena" in dest

    def test_data_quality_checks_defined(self, usgs_earthquake_pipeline_config):
        """Test that full-model data quality metrics are configured."""
        dq = usgs_earthquake_pipeline_config["data_quality"]
        assert dq["enabled"] is True
        assert dq["required_columns"] == ["longitude", "latitude"]


class TestExtractLogic:
    """Tests for the extraction task."""

    def test_extract_data_parses_geojson_and_lands_raw_pages(self, usgs_earthquake_pipeline_config):
        """Parse USGS pages and preserve their original payloads in S3."""
        import json
        from datetime import UTC, datetime
        from pathlib import Path

        from dags.elt_pipeline import dag

        fixture_path = Path(__file__).parents[1] / "fixtures" / "usgs_earthquake_response.json"
        raw_response = fixture_path.read_text(encoding="utf-8")
        first_response_data = json.loads(raw_response)
        empty_response_data = {
            "type": "FeatureCollection",
            "features": [],
        }

        first_response = Mock(status_code=200, text=raw_response)
        first_response.json.return_value = first_response_data
        empty_response_text = json.dumps(empty_response_data)
        empty_response = Mock(status_code=200, text=empty_response_text)
        empty_response.json.return_value = empty_response_data

        http_hook = Mock()
        http_hook.run.side_effect = [first_response, empty_response]
        s3_hook = Mock()
        variable = Mock()
        variable.get.return_value = "test-raw-bucket"
        config = usgs_earthquake_pipeline_config
        config["source"]["pagination"]["default_limit"] = 1

        extract_data = dag.get_task("extract_data").python_callable
        with patch.dict(
            extract_data.__globals__,
            {
                "HttpHook": Mock(return_value=http_hook),
                "S3Hook": Mock(return_value=s3_hook),
                "Variable": variable,
                "load_pipeline_config": Mock(return_value=config),
            },
        ):
            run_id = "scheduled__2026-12-05T00:00:00+00:00"
            result = extract_data(
                ds="2026-12-04",
                data_interval_end=datetime(2026, 12, 5, tzinfo=UTC),
                run_id=run_id,
            )

        assert result["record_count"] == 1
        assert result["raw_s3_keys"] == [
            "s3://test-raw-bucket/raw/usgs_earthquake_pipeline/2026-12-04/"
            "run_id=scheduled__2026-12-05T00%3A00%3A00%2B00%3A00/response_page_00000.json",
            "s3://test-raw-bucket/raw/usgs_earthquake_pipeline/2026-12-04/"
            "run_id=scheduled__2026-12-05T00%3A00%3A00%2B00%3A00/response_page_00001.json",
        ]
        assert [call.kwargs["data"] for call in http_hook.run.call_args_list] == [
            {
                "format": "geojson",
                "starttime": "1900-01-01",
                "orderby": "time",
                "updatedafter": "2026-12-03T00:00:00+00:00",
                "limit": 1,
                "offset": 1,
            },
            {
                "format": "geojson",
                "starttime": "1900-01-01",
                "orderby": "time",
                "updatedafter": "2026-12-03T00:00:00+00:00",
                "limit": 1,
                "offset": 2,
            },
        ]
        assert all(
            call.kwargs["extra_options"] == {"timeout": 30} for call in http_hook.run.call_args_list
        )
        assert [call.kwargs["bytes_data"] for call in s3_hook.load_bytes.call_args_list] == [
            raw_response.encode("utf-8"),
            empty_response_text.encode("utf-8"),
        ]

    def test_extract_data_fails_if_max_pages_could_truncate_results(
        self, usgs_earthquake_pipeline_config
    ):
        """Do not report success when the final allowed page is full."""
        import json
        from datetime import UTC, datetime
        from pathlib import Path

        from airflow.exceptions import AirflowException

        from dags.elt_pipeline import dag

        fixture_path = Path(__file__).parents[1] / "fixtures" / "usgs_earthquake_response.json"
        raw_response = fixture_path.read_text(encoding="utf-8")
        response = Mock(status_code=200, text=raw_response)
        response.json.return_value = json.loads(raw_response)
        http_hook = Mock()
        http_hook.run.return_value = response
        s3_hook = Mock()
        variable = Mock()
        variable.get.return_value = "test-raw-bucket"
        config = usgs_earthquake_pipeline_config
        config["source"]["pagination"]["default_limit"] = 1
        config["source"]["pagination"]["max_pages"] = 1

        extract_data = dag.get_task("extract_data").python_callable
        with patch.dict(
            extract_data.__globals__,
            {
                "HttpHook": Mock(return_value=http_hook),
                "S3Hook": Mock(return_value=s3_hook),
                "Variable": variable,
                "load_pipeline_config": Mock(return_value=config),
            },
        ):
            with pytest.raises(AirflowException, match="results may be incomplete"):
                extract_data(
                    ds="2026-12-04",
                    data_interval_end=datetime(2026, 12, 5, tzinfo=UTC),
                    run_id="scheduled__2026-12-05T00:00:00+00:00",
                )

        s3_hook.load_bytes.assert_called_once()


class TestCuratedStorage:
    """Tests for writing typed USGS events to curated Parquet and Glue."""

    def test_write_curated_data_lands_typed_parquet_by_ingestion_date(
        self, usgs_earthquake_pipeline_config
    ):
        from datetime import UTC, datetime
        from io import BytesIO
        from pathlib import Path

        import pyarrow.parquet as parquet

        from dags.elt_pipeline import dag

        raw_response = (
            Path(__file__).parents[1] / "fixtures" / "usgs_earthquake_response.json"
        ).read_text(encoding="utf-8")
        raw_key = "s3://test-raw-bucket/raw/usgs/response_page_00000.json"
        s3_hook = Mock()
        s3_hook.read_key.return_value = raw_response
        variable = Mock()
        variable.get.return_value = "test-curated-bucket"
        config = usgs_earthquake_pipeline_config

        write_curated_data = dag.get_task("write_curated_data").python_callable
        extract_metadata = {
            "record_count": 1,
            "raw_s3_keys": [raw_key],
            "execution_date": "2026-12-04",
        }
        run_id = "scheduled__2026-12-05T00:00:00+00:00"
        with patch.dict(
            write_curated_data.__globals__,
            {
                "S3Hook": Mock(return_value=s3_hook),
                "Variable": variable,
                "load_pipeline_config": Mock(return_value=config),
            },
        ):
            result = write_curated_data(extract_metadata, run_id=run_id)
            retry_result = write_curated_data(extract_metadata, run_id=run_id)
            later_run_result = write_curated_data(extract_metadata, run_id="manual__later")

        assert result["record_count"] == 1
        assert result["ingestion_date"] == "2026-12-04"
        assert result["curated_s3_key"].startswith(
            "curated/usgs_earthquake_pipeline/ingestion_date=2026-12-04/"
        )
        assert result["curated_s3_key"].endswith(".parquet")
        s3_hook.read_key.assert_has_calls(
            [
                call(
                    key="raw/usgs/response_page_00000.json",
                    bucket_name="test-raw-bucket",
                )
            ]
            * 3
        )
        write_calls = s3_hook.load_bytes.call_args_list
        assert write_calls[0].kwargs["key"] == retry_result["curated_s3_key"]
        assert write_calls[0].kwargs["key"] != later_run_result["curated_s3_key"]
        parquet_table = parquet.read_table(
            BytesIO(s3_hook.load_bytes.call_args.kwargs["bytes_data"])
        )
        row = parquet_table.to_pylist()[0]
        assert parquet_table.schema.names == [
            "event_id",
            "magnitude",
            "place",
            "event_time",
            "updated_at",
            "longitude",
            "latitude",
            "depth_km",
        ]
        assert row["event_id"] == "aka2026xzusxu"
        assert row["event_time"] == datetime.fromtimestamp(1796406021806 / 1000, tz=UTC).replace(
            tzinfo=None
        )
        assert row["updated_at"] == datetime.fromtimestamp(1796406114184 / 1000, tz=UTC).replace(
            tzinfo=None
        )

    def test_write_curated_data_skips_parquet_for_empty_batch(
        self, usgs_earthquake_pipeline_config
    ):
        import json

        from dags.elt_pipeline import dag

        s3_hook = Mock()
        s3_hook.read_key.return_value = json.dumps({"type": "FeatureCollection", "features": []})
        variable = Mock()
        variable.get.return_value = "test-curated-bucket"
        write_curated_data = dag.get_task("write_curated_data").python_callable

        with patch.dict(
            write_curated_data.__globals__,
            {
                "S3Hook": Mock(return_value=s3_hook),
                "Variable": variable,
                "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
            },
        ):
            result = write_curated_data(
                {
                    "record_count": 0,
                    "raw_s3_keys": ["s3://test-raw-bucket/raw/empty.json"],
                    "execution_date": "2026-12-04",
                },
                run_id="scheduled__2026-12-05T00:00:00+00:00",
            )

        assert result["record_count"] == 0
        assert result["curated_s3_key"] is None
        s3_hook.load_bytes.assert_not_called()

    def test_write_curated_data_rejects_record_count_mismatch(
        self, usgs_earthquake_pipeline_config
    ):
        from pathlib import Path

        from airflow.exceptions import AirflowException

        from dags.elt_pipeline import dag

        raw_response = (
            Path(__file__).parents[1] / "fixtures" / "usgs_earthquake_response.json"
        ).read_text(encoding="utf-8")
        s3_hook = Mock()
        s3_hook.read_key.return_value = raw_response
        write_curated_data = dag.get_task("write_curated_data").python_callable

        with patch.dict(
            write_curated_data.__globals__,
            {
                "S3Hook": Mock(return_value=s3_hook),
                "Variable": Mock(),
                "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
            },
        ):
            with pytest.raises(AirflowException, match="does not match extracted count"):
                write_curated_data(
                    {
                        "record_count": 2,
                        "raw_s3_keys": ["s3://test-raw-bucket/raw/response.json"],
                        "execution_date": "2026-12-04",
                    },
                    run_id="scheduled__2026-12-05T00:00:00+00:00",
                )

        s3_hook.load_bytes.assert_not_called()

    def test_register_glue_table_creates_contract_and_partition(
        self, usgs_earthquake_pipeline_config
    ):
        from botocore.exceptions import ClientError

        from dags.elt_pipeline import dag

        glue_client = Mock()
        glue_client.get_database.side_effect = ClientError(
            {"Error": {"Code": "EntityNotFoundException", "Message": "missing"}},
            "GetDatabase",
        )
        glue_client.get_table.side_effect = ClientError(
            {"Error": {"Code": "EntityNotFoundException", "Message": "missing"}},
            "GetTable",
        )
        hook = Mock()
        hook.get_conn.return_value = glue_client
        variable = Mock()
        variable.get.return_value = "test-glue-database"
        register_glue_table = dag.get_task("register_glue_table").python_callable

        with patch.dict(
            register_glue_table.__globals__,
            {
                "AwsBaseHook": Mock(return_value=hook),
                "Variable": variable,
                "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
            },
        ):
            result = register_glue_table(
                {
                    "record_count": 1,
                    "ingestion_date": "2026-12-04",
                    "curated_bucket": "test-curated-bucket",
                    "curated_s3_key": (
                        "curated/usgs_earthquake_pipeline/ingestion_date=2026-12-04/"
                        "part-run.parquet"
                    ),
                }
            )

        assert result == {
            "database": "test-glue-database",
            "table": "usgs_earthquake_pipeline",
        }
        glue_client.create_database.assert_called_once_with(
            DatabaseInput={"Name": "test-glue-database"}
        )
        glue_client.create_table.assert_called_once()
        table_input = glue_client.create_table.call_args.kwargs["TableInput"]
        assert table_input["StorageDescriptor"]["Columns"] == [
            {"Name": "event_id", "Type": "string"},
            {"Name": "magnitude", "Type": "double"},
            {"Name": "place", "Type": "string"},
            {"Name": "event_time", "Type": "timestamp"},
            {"Name": "updated_at", "Type": "timestamp"},
            {"Name": "longitude", "Type": "double"},
            {"Name": "latitude", "Type": "double"},
            {"Name": "depth_km", "Type": "double"},
        ]
        assert table_input["PartitionKeys"] == [{"Name": "ingestion_date", "Type": "string"}]
        partition_input = glue_client.create_partition.call_args.kwargs["PartitionInput"]
        assert partition_input["Values"] == ["2026-12-04"]
        assert partition_input["StorageDescriptor"]["Location"].endswith(
            "ingestion_date=2026-12-04/"
        )

    def test_register_glue_table_propagates_unexpected_aws_errors(
        self, usgs_earthquake_pipeline_config
    ):
        from botocore.exceptions import ClientError

        from dags.elt_pipeline import dag

        glue_client = Mock()
        access_error = ClientError(
            {"Error": {"Code": "AccessDeniedException", "Message": "denied"}},
            "GetDatabase",
        )
        glue_client.get_database.side_effect = access_error
        hook = Mock()
        hook.get_conn.return_value = glue_client
        register_glue_table = dag.get_task("register_glue_table").python_callable

        with patch.dict(
            register_glue_table.__globals__,
            {
                "AwsBaseHook": Mock(return_value=hook),
                "Variable": Mock(),
                "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
            },
        ):
            with pytest.raises(ClientError, match="AccessDeniedException"):
                register_glue_table(
                    {
                        "record_count": 1,
                        "ingestion_date": "2026-12-04",
                        "curated_bucket": "test-curated-bucket",
                        "curated_s3_key": "curated/file.parquet",
                    }
                )

        glue_client.create_database.assert_not_called()

    def test_register_glue_table_accepts_existing_partition_at_expected_location(
        self, usgs_earthquake_pipeline_config
    ):
        from botocore.exceptions import ClientError

        from dags.elt_pipeline import dag

        glue_client = Mock()
        glue_client.create_partition.side_effect = ClientError(
            {"Error": {"Code": "AlreadyExistsException", "Message": "exists"}},
            "CreatePartition",
        )
        glue_client.get_partition.return_value = {
            "Partition": {
                "StorageDescriptor": {
                    "Location": (
                        "s3://test-curated-bucket/"
                        "curated/usgs_earthquake_pipeline/ingestion_date=2026-12-04/"
                    )
                }
            }
        }
        hook = Mock()
        hook.get_conn.return_value = glue_client
        variable = Mock()
        variable.get.return_value = "test-glue-database"
        register_glue_table = dag.get_task("register_glue_table").python_callable

        with patch.dict(
            register_glue_table.__globals__,
            {
                "AwsBaseHook": Mock(return_value=hook),
                "Variable": variable,
                "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
            },
        ):
            result = register_glue_table(
                {
                    "record_count": 1,
                    "ingestion_date": "2026-12-04",
                    "curated_bucket": "test-curated-bucket",
                    "curated_s3_key": "curated/file.parquet",
                }
            )

        assert result["table"] == "usgs_earthquake_pipeline"
        glue_client.get_partition.assert_called_once_with(
            DatabaseName="test-glue-database",
            TableName="usgs_earthquake_pipeline",
            PartitionValues=["2026-12-04"],
        )

    def test_pipeline_registers_glue_after_curated_output(self):
        from dags.elt_pipeline import dag

        assert "write_curated_data" in dag.get_task("extract_data").downstream_task_ids
        assert "register_glue_table" in dag.get_task("write_curated_data").downstream_task_ids
        assert "transform_with_dbt" in dag.get_task("register_glue_table").downstream_task_ids


class TestTransformLogic:
    """Tests for transformation logic."""

    def test_transform_with_dbt_runs_tagged_build(self, tmp_path, usgs_earthquake_pipeline_config):
        """Build the current-state dbt model with the registered Glue source."""
        import json
        from pathlib import Path

        from dags.elt_pipeline import dag

        project_dir = tmp_path / "dbt"
        project_dir.mkdir()
        (project_dir / "dbt_project.yml").write_text("name: test\n", encoding="utf-8")
        (project_dir / "profiles.yml").write_text("profile: test\n", encoding="utf-8")
        values = {
            "dbt_project_dir": str(project_dir),
            "dbt_profiles_dir": str(project_dir),
            "dbt_target": "staging",
            "s3_athena_results_bucket": "test-results-bucket",
            "s3_curated_bucket": "test-curated-bucket",
            "glue_database_staging": "elt_staging",
            "athena_workgroup_staging": "elt-staging",
            "aws_default_region": "us-east-1",
            "aws_profile": "default",
            "dbt_command_timeout_seconds": "3600",
        }
        variable = Mock()
        variable.get.side_effect = lambda key, **kwargs: values[key]

        def run_dbt(command: list[str], **kwargs: object) -> Mock:
            profiles_path = Path(command[command.index("--profiles-dir") + 1])
            assert (profiles_path / "profiles.yml").read_text(encoding="utf-8") == "profile: test\n"
            return Mock(stdout="Completed successfully", stderr="")

        run = Mock(side_effect=run_dbt)
        transform_with_dbt = dag.get_task("transform_with_dbt").python_callable

        with (
            patch.dict(
                transform_with_dbt.__globals__,
                {
                    "Variable": variable,
                    "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
                    "shutil": shutil,
                    "subprocess": subprocess,
                },
            ),
            patch("shutil.which", return_value="dbt"),
            patch("subprocess.run", run),
        ):
            result = transform_with_dbt({"database": "elt_staging", "table": "usgs_events"})

        command = run.call_args.args[0]
        assert command[:2] == ["dbt", "build"]
        assert command[command.index("--select") + 1] == "tag:pipeline:usgs_earthquake_pipeline"
        profiles_dir = command[command.index("--profiles-dir") + 1]
        writable_dir = str(Path(profiles_dir).parent)
        assert profiles_dir != str(project_dir)
        assert not (Path(profiles_dir) / "profiles.yml").exists()
        assert command[command.index("--target-path") + 1].startswith(writable_dir)
        assert command[command.index("--log-path") + 1].startswith(writable_dir)
        assert json.loads(command[command.index("--vars") + 1]) == {
            "source_schema": "elt_staging",
            "source_table": "usgs_events",
        }
        assert run.call_args.kwargs["cwd"] == project_dir
        assert run.call_args.kwargs["timeout"] == 3600
        assert run.call_args.kwargs["env"]["DBT_ATHENA_S3_STAGING_DIR"] == (
            "s3://test-results-bucket/usgs_earthquake_pipeline/"
        )
        assert result == {
            "database": "elt_staging",
            "model": "earthquakes_current",
            "source_table": "usgs_events",
        }

    def test_transform_with_dbt_surfaces_build_failure(
        self, tmp_path, usgs_earthquake_pipeline_config
    ):
        from airflow.exceptions import AirflowException

        from dags.elt_pipeline import dag

        project_dir = tmp_path / "dbt"
        project_dir.mkdir()
        (project_dir / "dbt_project.yml").touch()
        (project_dir / "profiles.yml").touch()
        values = {
            "dbt_project_dir": str(project_dir),
            "dbt_profiles_dir": str(project_dir),
            "dbt_target": "staging",
            "s3_athena_results_bucket": "test-results-bucket",
            "s3_curated_bucket": "test-curated-bucket",
            "glue_database_staging": "elt_staging",
            "athena_workgroup_staging": "elt-staging",
            "aws_default_region": "us-east-1",
            "aws_profile": "default",
            "dbt_command_timeout_seconds": "3600",
        }
        variable = Mock()
        variable.get.side_effect = lambda key, **kwargs: values[key]
        run = Mock(
            side_effect=subprocess.CalledProcessError(
                1, ["dbt", "build"], output="dbt output", stderr="Athena query failed"
            )
        )
        transform_with_dbt = dag.get_task("transform_with_dbt").python_callable

        with (
            patch.dict(
                transform_with_dbt.__globals__,
                {
                    "Variable": variable,
                    "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
                    "shutil": shutil,
                    "subprocess": subprocess,
                },
            ),
            patch("shutil.which", return_value="dbt"),
            patch("subprocess.run", run),
        ):
            with pytest.raises(AirflowException, match="Athena query failed"):
                transform_with_dbt({"database": "elt_staging", "table": "usgs_events"})

    def test_transform_with_dbt_rejects_missing_project_file(
        self, tmp_path, usgs_earthquake_pipeline_config
    ):
        from airflow.exceptions import AirflowException

        from dags.elt_pipeline import dag

        project_dir = tmp_path / "missing-dbt-project"
        project_dir.mkdir()
        values = {
            "dbt_project_dir": str(project_dir),
            "dbt_profiles_dir": str(project_dir),
            "dbt_target": "staging",
            "s3_athena_results_bucket": "test-results-bucket",
            "s3_curated_bucket": "test-curated-bucket",
            "glue_database_staging": "elt_staging",
            "athena_workgroup_staging": "elt-staging",
            "aws_default_region": "us-east-1",
            "aws_profile": "default",
            "dbt_command_timeout_seconds": "3600",
        }
        variable = Mock()
        variable.get.side_effect = lambda key, **kwargs: values[key]
        run = Mock()
        transform_with_dbt = dag.get_task("transform_with_dbt").python_callable

        with (
            patch.dict(
                transform_with_dbt.__globals__,
                {
                    "Variable": variable,
                    "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
                    "shutil": shutil,
                    "subprocess": subprocess,
                },
            ),
            patch("shutil.which", return_value="dbt"),
            patch("subprocess.run", run),
        ):
            with pytest.raises(AirflowException, match="dbt_project.yml"):
                transform_with_dbt({"database": "elt_staging", "table": "usgs_events"})

        run.assert_not_called()

    def test_transform_with_dbt_reports_command_timeout(
        self, tmp_path, usgs_earthquake_pipeline_config
    ):
        from airflow.exceptions import AirflowException

        from dags.elt_pipeline import dag

        project_dir = tmp_path / "dbt"
        project_dir.mkdir()
        (project_dir / "dbt_project.yml").touch()
        (project_dir / "profiles.yml").touch()
        values = {
            "dbt_project_dir": str(project_dir),
            "dbt_profiles_dir": str(project_dir),
            "dbt_target": "staging",
            "s3_athena_results_bucket": "test-results-bucket",
            "s3_curated_bucket": "test-curated-bucket",
            "glue_database_staging": "elt_staging",
            "athena_workgroup_staging": "elt-staging",
            "aws_default_region": "us-east-1",
            "aws_profile": "default",
            "dbt_command_timeout_seconds": "3600",
        }
        variable = Mock()
        variable.get.side_effect = lambda key, **kwargs: values[key]
        run = Mock(side_effect=subprocess.TimeoutExpired(cmd=["dbt", "build"], timeout=3600))
        transform_with_dbt = dag.get_task("transform_with_dbt").python_callable

        with (
            patch.dict(
                transform_with_dbt.__globals__,
                {
                    "Variable": variable,
                    "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
                    "shutil": shutil,
                    "subprocess": subprocess,
                },
            ),
            patch("shutil.which", return_value="dbt"),
            patch("subprocess.run", run),
        ):
            with pytest.raises(AirflowException, match="3600-second timeout"):
                transform_with_dbt({"database": "elt_staging", "table": "usgs_events"})

    def test_partition_columns(self, usgs_earthquake_pipeline_config):
        """Test that partition columns are correctly defined."""
        partition_cols = usgs_earthquake_pipeline_config["destination"]["s3"]["partition_by"]
        assert partition_cols == ["ingestion_date"]


class TestDataQuality:
    """Tests for data quality checks."""

    def _run_quality_check(
        self,
        config,
        metric_values: tuple[int, int],
        query_state: str = "SUCCEEDED",
        query_reason: str = "",
    ):
        from dags.elt_pipeline import dag

        hook = Mock()
        hook.run_query.return_value = "query-id"
        hook.poll_query_status.return_value = query_state
        hook.get_query_results.return_value = {
            "ResultSet": {
                "Rows": [
                    {"Data": [{"VarCharValue": name} for name in ("rows", "nulls")]},
                    {"Data": [{"VarCharValue": str(value)} for value in metric_values]},
                ]
            }
        }
        hook.get_conn.return_value.get_query_execution.return_value = {
            "QueryExecution": {"Status": {"State": query_state, "StateChangeReason": query_reason}}
        }
        values = {
            "dq_min_row_count": "1",
            "dq_max_null_pct": "0.05",
            "s3_athena_results_bucket": "test-results-bucket",
            "athena_workgroup_staging": "test-workgroup",
        }
        variable = Mock()
        variable.get.side_effect = lambda key: values[key]
        data_quality_checks = dag.get_task("data_quality_checks").python_callable

        with patch.dict(
            data_quality_checks.__globals__,
            {
                "AthenaHook": Mock(return_value=hook),
                "Variable": variable,
                "load_pipeline_config": Mock(return_value=config),
            },
        ):
            result = data_quality_checks(
                {
                    "database": "elt_staging",
                    "model": "earthquakes_current",
                    "source_table": "usgs_earthquake_pipeline",
                }
            )
        return result, hook

    def test_data_quality_config_targets_coordinates_not_checked_by_dbt(
        self, usgs_earthquake_pipeline_config
    ):
        """Configure the null-rate check only for coordinates not checked by dbt."""
        quality = usgs_earthquake_pipeline_config["data_quality"]

        assert quality["enabled"] is True
        assert quality["required_columns"] == ["longitude", "latitude"]
        assert "unique_key" not in quality

    def test_data_quality_checks_pass_and_query_the_transformed_model(
        self, usgs_earthquake_pipeline_config
    ):
        """Run metrics on the full dbt model and return them when thresholds pass."""
        result, hook = self._run_quality_check(
            usgs_earthquake_pipeline_config,
            metric_values=(100, 2),
        )

        assert result["status"] == "passed"
        assert result["row_count"] == 100
        assert result["null_pct"] == pytest.approx(0.01)
        assert "duplicate_pct" not in result
        query_arguments = hook.run_query.call_args.kwargs
        query = query_arguments["query"]
        assert "FROM elt_staging.earthquakes_current" in query
        assert "ingestion_date" not in query
        assert query_arguments["query_context"] == {"Database": "elt_staging"}
        assert query_arguments["result_configuration"] == {
            "OutputLocation": "s3://test-results-bucket/usgs_earthquake_pipeline/"
        }
        assert query_arguments["workgroup"] == "test-workgroup"
        hook.poll_query_status.assert_called_once_with(
            "query-id",
            max_polling_attempts=120,
            sleep_time=5,
        )

    @pytest.mark.parametrize(
        ("metric_values", "message"),
        [
            ((0, 0), "row_count 0 is below minimum 1"),
            ((100, 11), "null_pct 5.5000% exceeds maximum 5.0000%"),
        ],
    )
    def test_data_quality_checks_fail_when_metrics_exceed_thresholds(
        self, usgs_earthquake_pipeline_config, metric_values, message
    ):
        """Fail with a specific explanation when a quality threshold is exceeded."""
        from airflow.exceptions import AirflowException

        from dags.elt_pipeline import dag

        hook = Mock()
        hook.run_query.return_value = "query-id"
        hook.poll_query_status.return_value = "SUCCEEDED"
        hook.get_query_results.return_value = {
            "ResultSet": {
                "Rows": [
                    {"Data": [{}] * 4},
                    {"Data": [{"VarCharValue": str(value)} for value in metric_values]},
                ]
            }
        }
        values = {
            "dq_min_row_count": "1",
            "dq_max_null_pct": "0.05",
            "s3_athena_results_bucket": "test-results-bucket",
            "athena_workgroup_staging": "test-workgroup",
        }
        variable = Mock()
        variable.get.side_effect = lambda key: values[key]
        data_quality_checks = dag.get_task("data_quality_checks").python_callable

        with patch.dict(
            data_quality_checks.__globals__,
            {
                "AthenaHook": Mock(return_value=hook),
                "Variable": variable,
                "load_pipeline_config": Mock(return_value=usgs_earthquake_pipeline_config),
            },
        ):
            with pytest.raises(AirflowException, match=message):
                data_quality_checks(
                    {
                        "database": "elt_staging",
                        "model": "earthquakes_current",
                        "source_table": "usgs_earthquake_pipeline",
                    }
                )

    def test_data_quality_checks_report_athena_query_failure(self, usgs_earthquake_pipeline_config):
        """Surface Athena's failure state and reason instead of treating it as empty data."""
        from airflow.exceptions import AirflowException

        with pytest.raises(AirflowException, match=r"state FAILED\): invalid table"):
            self._run_quality_check(
                usgs_earthquake_pipeline_config,
                metric_values=(0, 0),
                query_state="FAILED",
                query_reason="invalid table",
            )


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
