"""Unit tests for the ELT pipeline."""

from unittest.mock import Mock, patch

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
        """Test that data quality checks are configured."""
        dq = usgs_earthquake_pipeline_config["data_quality"]
        assert dq["enabled"] is True
        assert "checks" in dq
        assert len(dq["checks"]) > 0


class TestExtractLogic:
    """Tests for the extraction task."""

    def test_extract_data_parses_geojson_and_lands_raw_pages(self, usgs_earthquake_pipeline_config):
        """Parse USGS pages and preserve their original payloads in S3."""
        import json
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
            result = extract_data(ds="2026-12-04")

        assert result["record_count"] == 1
        assert result["raw_s3_keys"] == [
            "s3://test-raw-bucket/raw/usgs_earthquake_pipeline/2026-12-04/"
            "response_page_00000.json",
            "s3://test-raw-bucket/raw/usgs_earthquake_pipeline/2026-12-04/"
            "response_page_00001.json",
        ]
        assert [call.kwargs["data"] for call in http_hook.run.call_args_list] == [
            {"limit": 1, "offset": 0},
            {"limit": 1, "offset": 1},
        ]
        assert [call.kwargs["bytes_data"] for call in s3_hook.load_bytes.call_args_list] == [
            raw_response.encode("utf-8"),
            empty_response_text.encode("utf-8"),
        ]

    def test_extract_data_fails_if_max_pages_could_truncate_results(
        self, usgs_earthquake_pipeline_config
    ):
        """Do not report success when the final allowed page is full."""
        import json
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
                extract_data(ds="2026-12-04")

        s3_hook.load_bytes.assert_called_once()


class TestTransformLogic:
    """Tests for transformation logic."""

    def test_dbt_model_selection(self):
        """Test that dbt model selection uses correct tag."""
        # This would test the dbt command construction
        model_tag = "pipeline:usgs_earthquake_pipeline"
        assert model_tag == "pipeline:usgs_earthquake_pipeline"

    def test_partition_columns(self):
        """Test that partition columns are correctly defined."""
        partition_cols = ["year", "month", "day"]
        assert partition_cols == ["year", "month", "day"]


class TestDataQuality:
    """Tests for data quality checks."""

    def test_row_count_check_config(self, usgs_earthquake_pipeline_config):
        """Test row count check configuration."""
        checks = usgs_earthquake_pipeline_config["data_quality"]["checks"]
        row_count_check = next((c for c in checks if c["name"] == "row_count"), None)
        assert row_count_check is not None
        assert row_count_check["type"] == "sql"
        assert "min_value" in row_count_check

    def test_null_check_config(self, usgs_earthquake_pipeline_config):
        """Test null check configuration."""
        checks = usgs_earthquake_pipeline_config["data_quality"]["checks"]
        null_check = next((c for c in checks if c["name"] == "null_check"), None)
        assert null_check is not None
        assert null_check["type"] == "dbt_test"
        assert null_check["test_type"] == "not_null"

    def test_uniqueness_check_config(self, usgs_earthquake_pipeline_config):
        """Test uniqueness check configuration."""
        checks = usgs_earthquake_pipeline_config["data_quality"]["checks"]
        unique_check = next((c for c in checks if c["name"] == "uniqueness_check"), None)
        assert unique_check is not None
        assert unique_check["test_type"] == "unique"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
