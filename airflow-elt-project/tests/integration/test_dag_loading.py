"""Integration tests for DAG loading and task execution."""

import platform

import pytest

# Airflow does not support native Windows, and its test DB setup fails on macOS here.
# These tests run on Linux (CI, WSL2, or Docker).
pytestmark = pytest.mark.skipif(
    platform.system() in {"Windows", "Darwin"},
    reason="Airflow DAG tests run on Linux only (unsupported on Windows/macOS)",
)


class TestDAGLoading:
    """Tests that all DAGs load without errors."""

    def test_dag_bag_loads_without_errors(self, dag_bag):
        """Test that DagBag loads without import errors."""
        assert len(dag_bag.import_errors) == 0, f"DAG import errors: {dag_bag.import_errors}"

    def test_usgs_earthquake_pipeline_dag_exists(self, dag_bag):
        """Test that the sample ELT pipeline DAG exists."""
        dag_id = "usgs_earthquake_pipeline"
        assert dag_id in dag_bag.dags, f"DAG {dag_id} not found in DagBag"

    def test_dag_has_correct_schedule(self, dag_bag):
        """Test that the DAG has the correct schedule."""
        dag = dag_bag.get_dag("usgs_earthquake_pipeline")
        assert dag.schedule_interval == "@daily"

    def test_dag_has_catchup_false(self, dag_bag):
        """Test that catchup is disabled."""
        dag = dag_bag.get_dag("usgs_earthquake_pipeline")
        assert dag.catchup is False

    def test_dag_has_max_active_runs(self, dag_bag):
        """Test that max_active_runs is set."""
        dag = dag_bag.get_dag("usgs_earthquake_pipeline")
        assert dag.max_active_runs == 1

    def test_dag_has_tags(self, dag_bag):
        """Test that DAG has expected tags."""
        dag = dag_bag.get_dag("usgs_earthquake_pipeline")
        expected_tags = {"elt", "portfolio", "aws"}
        assert expected_tags.issubset(set(dag.tags))


class TestDAGStructure:
    """Tests for DAG task structure."""

    @pytest.mark.parametrize(
        "task_id",
        [
            "extract_data",
            "write_curated_data",
            "register_glue_table",
            "transform_with_dbt",
            "data_quality_checks",
        ],
    )
    def test_dag_has_expected_pipeline_task(self, dag_bag, task_id):
        """Test that the pipeline DAG contains each expected task."""
        dag = dag_bag.get_dag("usgs_earthquake_pipeline")

        assert task_id in dag.task_ids


class TestTaskDependencies:
    """Tests for the pipeline task dependency chain."""

    @pytest.mark.parametrize(
        ("upstream_task_id", "downstream_task_id"),
        [
            ("extract_data", "write_curated_data"),
            ("write_curated_data", "register_glue_table"),
            ("register_glue_table", "transform_with_dbt"),
            ("transform_with_dbt", "data_quality_checks"),
        ],
    )
    def test_pipeline_tasks_run_in_dependency_order(
        self, dag_bag, upstream_task_id, downstream_task_id
    ):
        """Test that each pipeline task depends on the preceding task."""
        dag = dag_bag.get_dag("usgs_earthquake_pipeline")
        upstream_task = dag.get_task(upstream_task_id)

        assert downstream_task_id in upstream_task.downstream_task_ids


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
