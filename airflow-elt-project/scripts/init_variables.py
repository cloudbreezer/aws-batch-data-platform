"""Initialize Airflow Variables from the project YAML configuration."""

from pathlib import Path

import yaml
from airflow.models import Variable


def load_variables_config(config_path: Path) -> dict[str, object]:
    """Load a mapping of Airflow Variables from YAML."""
    with config_path.open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    if not isinstance(config, dict):
        raise ValueError("Variables config must be a YAML mapping")

    variables = config.get("variables")
    if not isinstance(variables, dict) or not all(isinstance(key, str) for key in variables):
        raise ValueError("Variables config must contain a 'variables' mapping with string keys")

    return variables


def initialize_airflow_variables(variables: dict[str, object]) -> None:
    """Create or update configured Airflow Variables as strings."""
    for key, value in variables.items():
        Variable.set(key, str(value))


def main() -> None:
    """Initialize Airflow Variables from the mounted config file."""
    config_path = Path("/opt/airflow/config/variables.yaml")
    variables = load_variables_config(config_path)
    initialize_airflow_variables(variables)
    print(f"Initialized {len(variables)} Airflow Variable(s)")


if __name__ == "__main__":
    main()
