"""Tests for initializing Airflow Variables from YAML."""

from unittest.mock import Mock

import pytest

from scripts import init_variables


def test_load_variables_config_reads_variables_mapping(tmp_path):
    config_path = tmp_path / "variables.yaml"
    config_path.write_text("variables:\n  region: us-east-1\n", encoding="utf-8")

    assert init_variables.load_variables_config(config_path) == {"region": "us-east-1"}


def test_load_variables_config_rejects_missing_variables_section(tmp_path):
    config_path = tmp_path / "variables.yaml"
    config_path.write_text("other: value\n", encoding="utf-8")

    with pytest.raises(ValueError, match="variables"):
        init_variables.load_variables_config(config_path)


def test_initialize_airflow_variables_sets_string_values(monkeypatch):
    variable_set = Mock()
    monkeypatch.setattr(init_variables.Variable, "set", variable_set)

    init_variables.initialize_airflow_variables({"region": "us-east-1", "limit": 100})

    assert variable_set.call_args_list == [
        (("region", "us-east-1"), {}),
        (("limit", "100"), {}),
    ]
