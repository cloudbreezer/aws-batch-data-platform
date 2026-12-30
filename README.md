# aws-batch-data-platform

> **Status: Work in progress / under construction.** This is a personal portfolio project. Expect incomplete pieces, breaking changes, and rough edges.

A reproducible batch ELT pipeline that downloads data from a public API or dataset, writes partitioned Parquet to Amazon S3, registers the tables in the AWS Glue Data Catalog, and transforms and queries them with Amazon Athena and dbt. Airflow runs locally in Docker Compose, and Python dependencies are managed with `uv`.

The project focuses on one end-to-end pipeline with data quality checks, idempotent runs, cost controls, tests, and clear documentation. See [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md) for the architecture and implementation plan.

## The project in plain language

This project automates turning public earthquake data into information that can be queried and analyzed. Instead of manually downloading and preparing data, a repeatable workflow collects it, keeps a raw copy, organizes it for analysis, and produces a current view of earthquake events.

### How it works

1. Airflow coordinates the workflow locally using Docker. This avoids the ongoing cost of running a managed Airflow service.
2. The workflow downloads earthquake updates from the U.S. Geological Survey (USGS) public API.
3. It saves the original responses and cleaned, typed Parquet data in Amazon S3. Parquet is a compact format suited to analytics.
4. AWS Glue records where the datasets are and how they are structured. Athena can then query them with SQL.
5. dbt transforms the data into a current-events model, keeping the latest update for each earthquake.

Terraform describes the AWS resources, while automated tests and GitHub Actions help catch code and pipeline issues as changes are made.

### Why build it this way?

- **Repeatability:** the same workflow can be run again without relying on manual data preparation.
- **Traceability:** keeping the original responses makes it possible to inspect what the source provided.
- **Analytics-ready data:** partitioned Parquet and a catalog make the data easier and more efficient to query.
- **Cost awareness:** Airflow runs locally; AWS is used for storage and analytics rather than a continuously running orchestration service.

### Current progress

The pipeline, dbt model, unit tests, and DAG structure checks are implemented. GitHub Actions runs linting, unit and integration tests, and static Terraform checks. A staging dbt build passed all five dbt data tests. A full staging Airflow run extracted and curated 1,546 records, built the current-events model, and passed the data-quality task with 9,310 model rows and 0% nulls in required coordinates. Production deployment and the portfolio presentation are future work.
