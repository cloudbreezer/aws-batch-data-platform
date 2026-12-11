"""Tests for syncing Airflow connections from YAML."""

from pathlib import Path
from unittest.mock import Mock

from airflow.models.connection import Connection

from scripts import init_connections


def test_load_connections_config_keeps_usgs_host_in_connection_entry():
    config_path = Path(__file__).parents[2] / "config" / "connections.yaml"

    connections = init_connections.load_connections_config(str(config_path))
    source_api = next(
        connection for connection in connections if connection["conn_id"] == "source_api"
    )

    assert source_api["host"] == "https://earthquake.usgs.gov"


def test_create_or_update_connection_clears_stale_extras():
    session = Mock()
    existing_connection = Connection(conn_id="source_api", extra='{"timeout": 30}')
    session.query.return_value.filter.return_value.first.return_value = existing_connection

    updated_connection = init_connections.create_or_update_connection(
        session,
        {
            "conn_id": "source_api",
            "conn_type": "http",
            "host": "https://earthquake.usgs.gov",
            "extra": {},
        },
    )

    assert updated_connection is existing_connection
    assert updated_connection.extra == "{}"
