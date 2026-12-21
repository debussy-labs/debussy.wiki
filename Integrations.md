# Integrations

What Debussy works with today, with the limits worth knowing, and what is planned. The [README](https://github.com/debussy-labs/debussy#whats-supported) has the short version; the [roadmap issues](https://github.com/debussy-labs/debussy/issues?q=is%3Aopen+label%3Afeature) have the plans in detail. Each integration comes with an [extra](User's-Guide#installation), so you install only what you use.

## Orchestrators

| Orchestrator | Status | Notes |
| --- | --- | --- |
| Apache Airflow 3.4+ | Supported | `load_dags` builds one DAG per pipeline. Managed: Cloud Composer 3, Amazon MWAA, Astronomer (check that they offer Airflow 3.4). Extra `airflow` (or `airflow-gcp`, `airflow-aws`, `airflow-azure`). |
| Local (`debussy run`) | Supported | The same tasks, run in-process. No scheduler: run it by hand, in CI, or from cron, a Kubernetes CronJob or Cloud Scheduler. Base install. |
| Prefect, Dagster, Kestra | Planned | |

## Engines

| Engine | Status | Notes |
| --- | --- | --- |
| pandas | Supported, the default | RDBMS extraction and reverse ETL loads, inside the task. The whole extraction result is held in memory. Base install. |
| Spark | Supported | RDBMS extraction and reverse ETL loads over JDBC, for MySQL, PostgreSQL, SQL Server, SQLite and Ingres. Runners: `local` (`spark-submit` on the task's machine, any platform; extra `spark` and Java 17 or 21), `dataproc` and `dataproc_serverless` (Google Cloud). |
| dbt | Supported | `dbt_transformation` pipelines run `dbt run` (dbt 1.10 and later), on Airflow and with `debussy run`, on BigQuery (extra `dbt`) and DuckDB (extra `dbt-duckdb`). Not on Actian: there is no dbt adapter. |
| Spark on EMR | Planned | The next Spark runner. |
| dbt v2, one task per dbt model, SQLMesh, a native SQL engine | Planned / under evaluation | [#121](https://github.com/debussy-labs/debussy/issues/121) |
| polars | Planned | |

## Platforms

The cloud the data platform runs on: every bucket of the environment lives there ([Environment and data layers](Environment-and-data-layers)).

| Platform | Storage | Credentials, locally | Extras |
| --- | --- | --- | --- |
| Google Cloud | Cloud Storage | `DEBUSSY__GCP__<ID>`, else Application Default Credentials | `gcp`, `airflow-gcp` |
| AWS | S3 | `DEBUSSY__AWS__<ID>`, else boto3's default chain | `aws`, `airflow-aws` |
| Azure | ADLS Gen2 | `DEBUSSY__AZURE__<ID>`, else `DefaultAzureCredential` | `azure`, `airflow-azure` |
| No cloud | Local folders | none | `nocloud` |

## File formats

| Format | Where | Status |
| --- | --- | --- |
| [Apache Parquet](https://parquet.apache.org/) | The raw vault (every ingestion), and the files a reverse ETL exports (recommended: it keeps the column types and NULLs) | Supported |
| CSV | Files a reverse ETL exports | Supported |
| JSON | Files a reverse ETL exports | Supported |
| [Apache Iceberg](https://iceberg.apache.org/), [Delta Lake](https://delta.io/), [Apache Hudi](https://hudi.apache.org/) | The raw vault, as open table formats | Planned |
| [Apache Avro](https://avro.apache.org/), [Apache ORC](https://orc.apache.org/) | The raw vault and reverse ETL exports | Planned |

## Warehouses

| Warehouse | Status | Reads the raw vault from | Notes |
| --- | --- | --- | --- |
| BigQuery | Supported | Cloud Storage | Provider operators on Airflow. |
| Actian Data Platform (Warehouse, Analytics Engine) | Supported | Cloud Storage, S3, ADLS | Its own connection, over ODBC (`actian`) or JDBC (`actian-jdbc`). On Airflow its actions run in the task, so the workers need the driver. dbt is not supported on Actian. |
| DuckDB | Supported | Local folders | For local runs, tests and development. On Airflow, one writer at a time. |
| Snowflake, Databricks | Planned | | |

## Sources (ingestion)

| Source | pandas | Spark | Notes |
| --- | --- | --- | --- |
| MySQL | Yes (`mysql`) | Yes | |
| PostgreSQL | Yes (`postgresql`) | Yes | |
| SQL Server | Yes (`mssql`) | Yes | No read-only session: give the user only `SELECT`. |
| SQLite | Yes | Yes | |
| Ingres, Actian X, Vector, Actian Data Platform | Yes (`actian` or `actian-jdbc`) | Yes | |
| Other SQLAlchemy databases | Yes, untested | No | |
| BigQuery (a query) | `bigquery_ingestion` pipelines | | Needs BigQuery. |
| Oracle, Db2, Informix, Zen and more | Planned | | |

Source connections come from a secret (GCP Secret Manager), an environment variable, a file or a connection id; the pandas engine reads in a read-only session.

## Reverse ETL destinations

| Destination | Locally | On Airflow | Extras |
| --- | --- | --- | --- |
| MySQL, PostgreSQL, SQL Server, SQLite | Yes, with pandas or Spark | Yes | `mysql`, `postgresql`, `mssql` (`airflow-*` for the provider's hook) |
| Cloud Storage (`gcs`) | Yes | Yes | `gcp` |
| S3 (`s3`) | Yes | Yes | `aws`, `airflow-aws` |
| ADLS Gen2 (`adls`) | Yes | Yes | `azure`, `airflow-azure` |
| Azure Blob Storage (`azure_blob`) | No | Yes | `airflow-azure` |
| SFTP (`sftp`) | Yes | Yes | `sftp`, `airflow-sftp` |
| A local path (`local`) | Yes | Yes | |

## Adding one

A new database, warehouse, cloud, engine or orchestrator is added by implementing a small contract, with no change to the core: the [Contributing Guide](Contributing-Guide#where-to-add-things) says where each goes. Proposals and pull requests are welcome.
