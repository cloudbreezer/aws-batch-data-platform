"""
ELT Pipeline DAG
Extracts data from a public API, loads to S3/Glue, transforms with dbt/Athena.
"""

import json
import logging
import os
import re
import shutil
import subprocess
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, TypedDict, cast
from urllib.parse import quote, urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.http.hooks.http import HttpHook
from botocore.exceptions import ClientError

from airflow_elt_project.usgs_earthquake import EarthquakeEvent, parse_earthquake_response

if TYPE_CHECKING:
    from mypy_boto3_athena.client import AthenaClient
    from mypy_boto3_glue.client import GlueClient
    from mypy_boto3_glue.type_defs import (
        PartitionInputTypeDef,
        StorageDescriptorTypeDef,
        TableInputTypeDef,
    )


class ExtractMetadata(TypedDict):
    """Metadata passed from extraction to curated storage."""

    record_count: int
    raw_s3_keys: list[str]
    execution_date: str


class CuratedMetadata(TypedDict):
    """Metadata passed from curated storage to catalog registration."""

    record_count: int
    ingestion_date: str
    curated_bucket: str
    curated_s3_key: str | None


class GlueMetadata(TypedDict):
    """Glue catalog identifiers passed to downstream tasks."""

    database: str
    table: str


class TransformMetadata(TypedDict):
    """dbt model identifiers passed to downstream tasks."""

    database: str
    model: str
    source_table: str


# Load pipeline configuration
def load_pipeline_config():
    """Load and validate pipeline configuration."""
    config_path = "/opt/airflow/config/pipelines/usgs_earthquake_pipeline.yaml"
    with open(config_path) as f:
        return yaml.safe_load(f)


# DAG-level constants (used only for DAG definition at import time;
# pipeline config is loaded lazily inside each task to avoid failing
# DAG parsing when the config file is unavailable)
PIPELINE_NAME = "usgs_earthquake_pipeline"
PIPELINE_DESCRIPTION = "Extract from public API, load to S3/Glue, transform with dbt/Athena"
PIPELINE_SCHEDULE = "@daily"
PIPELINE_START_DATE = "2024-01-01"
PIPELINE_CATCHUP = False
PIPELINE_MAX_ACTIVE_RUNS = 1
PIPELINE_TAGS = ["elt", "portfolio", "aws"]
DQ_ATHENA_POLL_INTERVAL_SECONDS = 5
LOGGER = logging.getLogger(__name__)

# Default arguments for the DAG
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id=PIPELINE_NAME,
    description=PIPELINE_DESCRIPTION,
    schedule_interval=PIPELINE_SCHEDULE,
    start_date=datetime.fromisoformat(PIPELINE_START_DATE),
    catchup=PIPELINE_CATCHUP,
    max_active_runs=PIPELINE_MAX_ACTIVE_RUNS,
    default_args=default_args,
    tags=PIPELINE_TAGS,
    doc_md=__doc__,
) as dag:

    @task(retries=3, retry_delay=timedelta(minutes=2))
    def extract_data(**context):
        """
        Extract data from the source API with pagination.
        Returns metadata about extracted data (not the data itself).
        """
        config = load_pipeline_config()
        source_config = config["source"]
        http_hook = HttpHook(
            method=source_config["method"],
            http_conn_id=source_config["connection_id"],
        )

        pagination = source_config["pagination"]
        execution_date = context["ds"]
        raw_bucket = Variable.get("s3_raw_bucket")
        raw_prefix = (
            config["destination"]["s3"]["raw_prefix"]
            .replace("{{ pipeline.name }}", PIPELINE_NAME)
            .replace("{{ ds }}", execution_date)
        )
        raw_prefix = f"{raw_prefix}run_id={quote(context['run_id'], safe='')}/"
        s3_hook = S3Hook(aws_conn_id="aws_default")
        raw_s3_keys = []
        record_count = 0
        page = 0
        max_pages = pagination.get("max_pages", 10)
        last_page_full = False

        while page < max_pages:
            params = dict(source_config.get("params", {}))
            updatedafter = context["data_interval_end"] - timedelta(
                hours=source_config["updatedafter_lookback_hours"]
            )
            params["updatedafter"] = updatedafter.isoformat()

            if pagination["type"] == "offset":
                params[pagination["limit_param"]] = pagination["default_limit"]
                params[pagination["offset_param"]] = (
                    pagination.get("start_offset", 0) + page * pagination["default_limit"]
                )

            response = http_hook.run(
                endpoint=source_config["endpoint"],
                data=params,
                headers=source_config.get("headers", {}),
                extra_options={"timeout": source_config["timeout_seconds"]},
            )

            if response.status_code != 200:
                raise Exception(f"API request failed: {response.status_code} - {response.text}")

            key = f"{raw_prefix}response_page_{page:05d}.json"
            s3_hook.load_bytes(
                bytes_data=response.text.encode("utf-8"),
                key=key,
                bucket_name=raw_bucket,
                replace=True,
            )
            raw_s3_keys.append(f"s3://{raw_bucket}/{key}")

            data = response.json()
            events = parse_earthquake_response(data)
            record_count += len(events)
            last_page_full = (
                pagination["type"] == "offset" and len(events) >= pagination["default_limit"]
            )

            if not events:
                break

            page += 1

            # Check if there are more pages
            if pagination["type"] == "offset" and len(events) < pagination["default_limit"]:
                break

        if page == max_pages and last_page_full:
            raise AirflowException(
                f"Reached max_pages={max_pages} with a full page; results may be incomplete."
            )

        return {
            "record_count": record_count,
            "raw_s3_keys": raw_s3_keys,
            "execution_date": execution_date,
        }

    @task
    def write_curated_data(extract_metadata: ExtractMetadata, run_id: str) -> CuratedMetadata:
        """Parse raw pages and append a schema-checked Parquet batch to S3."""
        config = load_pipeline_config()
        destination = config["destination"]["s3"]
        if destination["partition_by"] != ["ingestion_date"]:
            raise AirflowException("Curated output currently requires ingestion_date partitioning.")

        ingestion_date = extract_metadata["execution_date"]
        datetime.strptime(ingestion_date, "%Y-%m-%d")
        if not run_id:
            raise AirflowException("Airflow run_id is required to name the curated batch.")

        s3_hook = S3Hook(aws_conn_id="aws_default")
        events: list[EarthquakeEvent] = []
        for raw_s3_uri in extract_metadata["raw_s3_keys"]:
            parsed_uri = urlparse(raw_s3_uri)
            if parsed_uri.scheme != "s3" or not parsed_uri.netloc or not parsed_uri.path.strip("/"):
                raise AirflowException(f"Invalid raw S3 URI: {raw_s3_uri!r}")
            response_text = s3_hook.read_key(
                key=parsed_uri.path.lstrip("/"),
                bucket_name=parsed_uri.netloc,
            )
            try:
                response_data = json.loads(response_text)
            except json.JSONDecodeError as error:
                raise AirflowException(f"Raw S3 object is not valid JSON: {raw_s3_uri}") from error
            events.extend(parse_earthquake_response(response_data))

        expected_count = extract_metadata["record_count"]
        if len(events) != expected_count:
            raise AirflowException(
                f"Parsed record count {len(events)} does not match extracted count "
                f"{expected_count}."
            )

        curated_bucket = Variable.get("s3_curated_bucket")
        curated_prefix = destination["curated_prefix"].replace("{{ pipeline.name }}", PIPELINE_NAME)
        curated_s3_key = None
        if events:
            arrow_types = {
                "string": pa.string(),
                "double": pa.float64(),
                "timestamp": pa.timestamp("us"),
            }
            model_fields = config["data_model"]["fields"]
            try:
                schema = pa.schema(
                    [
                        pa.field(
                            field["name"],
                            arrow_types[field["type"]],
                            nullable=field["nullable"],
                        )
                        for field in model_fields
                    ]
                )
            except KeyError as error:
                raise AirflowException(
                    f"Unsupported field type in data model: {error.args[0]!r}"
                ) from error

            rows = []
            for event in events:
                row = asdict(event)
                # Glue timestamps are timezone-naive; encode the contract's UTC values as naive UTC.
                for timestamp_field in ("event_time", "updated_at"):
                    row[timestamp_field] = row[timestamp_field].astimezone(UTC).replace(tzinfo=None)
                rows.append(row)

            parquet_table = pa.Table.from_pylist(rows, schema=schema)
            parquet_buffer = BytesIO()
            pq.write_table(parquet_table, parquet_buffer, compression=destination["compression"])
            safe_run_id = quote(run_id, safe="")
            curated_s3_key = (
                f"{curated_prefix}ingestion_date={ingestion_date}/part-{safe_run_id}.parquet"
            )
            s3_hook.load_bytes(
                bytes_data=parquet_buffer.getvalue(),
                key=curated_s3_key,
                bucket_name=curated_bucket,
                replace=True,
            )

        return {
            "record_count": len(events),
            "ingestion_date": ingestion_date,
            "curated_bucket": curated_bucket,
            "curated_s3_key": curated_s3_key,
        }

    @task
    def register_glue_table(curated_metadata: CuratedMetadata) -> GlueMetadata:
        """Create or update the Glue table and register the curated date partition."""
        config = load_pipeline_config()
        glue_config = config["destination"]["glue"]
        s3_config = config["destination"]["s3"]
        database = Variable.get("glue_database_staging")
        table_name = glue_config["table_name"].replace("{{ pipeline.name }}", PIPELINE_NAME)
        curated_bucket = curated_metadata["curated_bucket"]
        curated_prefix = s3_config["curated_prefix"].replace("{{ pipeline.name }}", PIPELINE_NAME)
        model_fields = config["data_model"]["fields"]
        partition_names = s3_config["partition_by"]
        storage_descriptor: StorageDescriptorTypeDef = {
            "Location": f"s3://{curated_bucket}/{curated_prefix}",
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
            },
            "Columns": [{"Name": field["name"], "Type": field["type"]} for field in model_fields],
        }
        table_input: TableInputTypeDef = {
            "Name": table_name,
            "StorageDescriptor": storage_descriptor,
            "PartitionKeys": [{"Name": name, "Type": "string"} for name in partition_names],
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "classification": "parquet",
                "compressionType": s3_config["compression"],
            },
        }
        glue_client = cast(
            "GlueClient",
            AwsBaseHook(aws_conn_id="aws_default", client_type="glue").get_conn(),
        )

        try:
            glue_client.get_database(Name=database)
        except ClientError as error:
            if error.response["Error"]["Code"] != "EntityNotFoundException":
                raise
            if not glue_config["create_database_if_not_exists"]:
                raise
            glue_client.create_database(DatabaseInput={"Name": database})

        try:
            glue_client.get_table(DatabaseName=database, Name=table_name)
        except ClientError as error:
            if error.response["Error"]["Code"] != "EntityNotFoundException":
                raise
            glue_client.create_table(DatabaseName=database, TableInput=table_input)
        else:
            glue_client.update_table(DatabaseName=database, TableInput=table_input)

        curated_s3_key = curated_metadata["curated_s3_key"]
        if curated_s3_key is not None:
            ingestion_date = curated_metadata["ingestion_date"]
            partition_location = (
                f"s3://{curated_bucket}/{curated_prefix}ingestion_date={ingestion_date}/"
            )
            partition_input: PartitionInputTypeDef = {
                "Values": [ingestion_date],
                "StorageDescriptor": {**storage_descriptor, "Location": partition_location},
            }
            try:
                glue_client.create_partition(
                    DatabaseName=database,
                    TableName=table_name,
                    PartitionInput=partition_input,
                )
            except ClientError as error:
                if error.response["Error"]["Code"] != "AlreadyExistsException":
                    raise
                existing_partition = glue_client.get_partition(
                    DatabaseName=database,
                    TableName=table_name,
                    PartitionValues=[ingestion_date],
                )["Partition"]
                if existing_partition["StorageDescriptor"]["Location"] != partition_location:
                    raise AirflowException(
                        f"Glue partition {ingestion_date} points to an unexpected S3 location."
                    ) from error

        return {"database": database, "table": table_name}

    @task
    def transform_with_dbt(glue_metadata: GlueMetadata) -> TransformMetadata:
        """Build and test the tagged current-state model with dbt on Athena."""
        config = load_pipeline_config()
        transform_config = config["transform"]
        project_dir = Path(Variable.get("dbt_project_dir"))
        profiles_dir = Path(Variable.get("dbt_profiles_dir"))
        if not (project_dir / "dbt_project.yml").is_file():
            raise AirflowException(f"dbt project file not found: {project_dir / 'dbt_project.yml'}")
        if not (profiles_dir / "profiles.yml").is_file():
            raise AirflowException(f"dbt profiles file not found: {profiles_dir / 'profiles.yml'}")

        dbt_executable = shutil.which("dbt")
        if dbt_executable is None:
            raise AirflowException("dbt executable was not found on the Airflow worker PATH.")

        target = Variable.get("dbt_target")
        athena_bucket = Variable.get("s3_athena_results_bucket")
        curated_bucket = Variable.get("s3_curated_bucket")
        workgroup = Variable.get("athena_workgroup_staging")
        region = Variable.get("aws_default_region")
        profile = Variable.get("aws_profile", default_var="default")
        try:
            timeout = int(Variable.get("dbt_command_timeout_seconds", default_var="3600"))
        except ValueError as error:
            raise AirflowException("dbt_command_timeout_seconds must be an integer.") from error
        if timeout <= 0:
            raise AirflowException("dbt_command_timeout_seconds must be greater than zero.")

        athena_output = (
            config["destination"]["athena"]["output_location"]
            .replace("{{ var.value.s3_athena_results_bucket }}", athena_bucket)
            .replace("{{ pipeline.name }}", PIPELINE_NAME)
        )
        if not athena_output.startswith("s3://") or not athena_output.endswith("/"):
            raise AirflowException(f"Invalid Athena output location for dbt: {athena_output!r}")

        model_tag = transform_config["models_tag"].replace("{{ pipeline.name }}", PIPELINE_NAME)
        dbt_variables = json.dumps(
            {
                "source_schema": glue_metadata["database"],
                "source_table": glue_metadata["table"],
            }
        )
        command = [
            dbt_executable,
            "build",
            "--project-dir",
            str(project_dir),
            "--target",
            target,
            "--select",
            f"tag:{model_tag}",
            "--vars",
            dbt_variables,
        ]
        environment = os.environ.copy()
        environment.update(
            {
                "AWS_PROFILE": profile,
                "AWS_DEFAULT_REGION": region,
                "DBT_SCHEMA": glue_metadata["database"],
                "DBT_ATHENA_S3_STAGING_DIR": athena_output,
                "DBT_ATHENA_S3_DATA_DIR": (f"s3://{curated_bucket}/dbt/{PIPELINE_NAME}/"),
                "DBT_ATHENA_WORK_GROUP": workgroup,
            }
        )

        with TemporaryDirectory(prefix="airflow-dbt-") as temporary_directory:
            writable_dir = Path(temporary_directory)
            writable_profiles_dir = writable_dir / "profiles"
            writable_profiles_dir.mkdir()
            shutil.copyfile(profiles_dir / "profiles.yml", writable_profiles_dir / "profiles.yml")
            command.extend(
                [
                    "--profiles-dir",
                    str(writable_profiles_dir),
                    "--target-path",
                    str(writable_dir / "target"),
                    "--log-path",
                    str(writable_dir / "logs"),
                ]
            )
            try:
                result = subprocess.run(
                    command,
                    cwd=project_dir,
                    env=environment,
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                )
            except subprocess.CalledProcessError as error:
                details = (error.stderr or error.stdout or "").strip()
                raise AirflowException(
                    f"dbt build failed with exit code {error.returncode}: {details}"
                ) from error
            except subprocess.TimeoutExpired as error:
                raise AirflowException(
                    f"dbt build exceeded its {timeout}-second timeout."
                ) from error

        LOGGER.info("dbt build completed: %s", result.stdout.strip())
        return {
            "database": glue_metadata["database"],
            "model": "earthquakes_current",
            "source_table": glue_metadata["table"],
        }

    @task
    def data_quality_checks(
        transform_metadata: TransformMetadata,
    ) -> dict[str, str | int | float]:
        """Measure row count and coordinate nulls in the dbt model."""
        config = load_pipeline_config()
        quality_config = config["data_quality"]
        if not quality_config["enabled"]:
            LOGGER.info("Data quality checks are disabled.")
            return {"status": "skipped"}

        database = transform_metadata["database"]
        model = transform_metadata["model"]
        required_columns = quality_config["required_columns"]
        if not required_columns:
            raise AirflowException("Data-quality required_columns must not be empty.")
        identifier_pattern = r"[A-Za-z_][A-Za-z0-9_]*"
        identifiers = [database, model, *required_columns]
        if any(re.fullmatch(identifier_pattern, identifier) is None for identifier in identifiers):
            raise AirflowException(
                "Data-quality database, model, and column names must be SQL identifiers."
            )

        query_timeout_seconds = quality_config["query_timeout_seconds"]
        if (
            not isinstance(query_timeout_seconds, int)
            or isinstance(query_timeout_seconds, bool)
            or query_timeout_seconds <= 0
        ):
            raise AirflowException("Data-quality query_timeout_seconds must be a positive integer.")

        try:
            minimum_row_count = int(Variable.get("dq_min_row_count"))
            maximum_null_pct = float(Variable.get("dq_max_null_pct"))
        except (TypeError, ValueError) as error:
            raise AirflowException("Data-quality thresholds must be numeric.") from error
        if minimum_row_count < 0:
            raise AirflowException("dq_min_row_count must not be negative.")
        if not 0 <= maximum_null_pct <= 1:
            raise AirflowException("dq_max_null_pct must be between 0 and 1.")

        null_count_expression = " + ".join(
            f"CASE WHEN {column} IS NULL THEN 1 ELSE 0 END" for column in required_columns
        )
        table_name = f"{database}.{model}"
        query = f"""
            SELECT
                COUNT(*) AS row_count,
                COALESCE(SUM({null_count_expression}), 0) AS null_count
            FROM {table_name}
        """

        athena_bucket = Variable.get("s3_athena_results_bucket")
        workgroup = Variable.get("athena_workgroup_staging")
        athena_output = (
            config["destination"]["athena"]["output_location"]
            .replace("{{ var.value.s3_athena_results_bucket }}", athena_bucket)
            .replace("{{ pipeline.name }}", PIPELINE_NAME)
        )
        if not athena_output.startswith("s3://") or not athena_output.endswith("/"):
            raise AirflowException(
                f"Invalid Athena output location for data quality: {athena_output!r}"
            )

        athena_hook = AthenaHook(aws_conn_id="aws_default")
        query_execution_id = athena_hook.run_query(
            query=query,
            query_context={"Database": database},
            result_configuration={"OutputLocation": athena_output},
            workgroup=workgroup,
        )
        query_state = athena_hook.poll_query_status(
            query_execution_id,
            max_polling_attempts=max(
                1,
                (query_timeout_seconds + DQ_ATHENA_POLL_INTERVAL_SECONDS - 1)
                // DQ_ATHENA_POLL_INTERVAL_SECONDS,
            ),
            sleep_time=DQ_ATHENA_POLL_INTERVAL_SECONDS,
        )
        if query_state != "SUCCEEDED":
            athena_client = cast("AthenaClient", athena_hook.get_conn())
            execution = athena_client.get_query_execution(QueryExecutionId=query_execution_id)[
                "QueryExecution"
            ]
            status = execution["Status"]
            reason = (
                status.get("StateChangeReason")
                or status.get("AthenaError", {}).get("ErrorMessage")
                or "No failure details returned by Athena."
            )
            raise AirflowException(
                f"Data-quality Athena query {query_execution_id} did not complete "
                f"successfully (state {query_state or 'unknown'}): {reason}"
            )

        results = athena_hook.get_query_results(query_execution_id)
        if results is None:
            raise AirflowException(
                f"Data-quality Athena query {query_execution_id} succeeded but returned no results."
            )
        rows = results.get("ResultSet", {}).get("Rows", [])
        if len(rows) < 2:
            raise AirflowException(
                f"Data-quality Athena query {query_execution_id} returned no metric row."
            )
        try:
            row_count, null_count = (int(cell["VarCharValue"]) for cell in rows[1]["Data"])
        except (IndexError, KeyError, TypeError, ValueError) as error:
            raise AirflowException(
                f"Data-quality Athena query {query_execution_id} returned invalid metrics."
            ) from error

        null_pct = null_count / (row_count * len(required_columns)) if row_count else 0.0
        LOGGER.info(
            "Data-quality metrics for %s.%s: rows=%d, null_pct=%.2f%%",
            database,
            model,
            row_count,
            null_pct * 100,
        )

        failures = []
        if row_count < minimum_row_count:
            failures.append(f"row_count {row_count} is below minimum {minimum_row_count}")
        if null_pct > maximum_null_pct:
            failures.append(f"null_pct {null_pct:.4%} exceeds maximum {maximum_null_pct:.4%}")
        if failures:
            raise AirflowException(
                f"Data-quality checks failed for {database}.{model}: " + "; ".join(failures)
            )

        return {
            "status": "passed",
            "database": database,
            "model": model,
            "row_count": row_count,
            "null_pct": null_pct,
        }

    # Task dependencies
    # Airflow accepts XComArg values here, but mypy treats the decorated tasks as plain callables.
    extract_metadata = extract_data()  # type: ignore[arg-type, call-arg, misc]
    curated_metadata = write_curated_data(extract_metadata)  # type: ignore[arg-type, call-arg, misc]
    glue_metadata = register_glue_table(curated_metadata)  # type: ignore[arg-type, call-arg, misc]
    transform_result = transform_with_dbt(glue_metadata)  # type: ignore[arg-type, call-arg, misc]
    dq_result = data_quality_checks(transform_result)  # type: ignore[arg-type, call-arg, misc]

    # Set dependencies
    extract_metadata >> curated_metadata >> glue_metadata >> transform_result >> dq_result
