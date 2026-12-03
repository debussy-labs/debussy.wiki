<img src="https://raw.githubusercontent.com/debussy-labs/debussy/main/docs/images/debussy_logo.png" alt="Debussy logo" width="200" />

## Debussy
1. <a href="#what">What Is Debussy?</a>
2. <a href="#purpose">What Is Debussy For?</a>
3. <a href="#architecture">How Does Debussy Work?</a>
4. <a href="#getting-started">Getting Started</a>
5. <a href="#links">Useful Links</a>

> **Debussy 2.0 is coming.** The package is renamed from `debussy_concert` to `debussy`, requires Python 3.11+ and Airflow 3.4+, and can now run pipelines without Airflow, and even without a cloud. Upgrading from 1.x? Read the [changelog](https://github.com/debussy-labs/debussy/blob/main/CHANGELOG.md) and the [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md).

<a name="what" />

## What Is Debussy?

Debussy is a free, open-source, opinionated data architecture and engineering framework. It helps data analysts and engineers build better data platforms through first-class, low-code, self-service pipelines.

Modern data platforms have no shortage of tools: orchestrators (e.g. [Apache Airflow](https://airflow.apache.org/), [Prefect](https://www.prefect.io/), [Dagster](https://dagster.io/)), distributed processing engines (e.g. [Apache Spark](https://spark.apache.org/), [Apache Beam](https://beam.apache.org/)) and transformation tools (e.g. [dbt](https://www.getdbt.com/)). Yet each new pipeline still tends to become a project of its own, and software engineering practices such as DRY, KISS and YAGNI are rarely applied. These tools share core concepts but use very different syntaxes, which makes migrations daunting, and adopting them does not by itself produce sound data architecture.

Debussy is a code generation engine for data pipelines. Its musical semantic model decouples pipeline logic from the orchestrator, and it ships pipeline templates with data architecture best practices built in.

<a name="purpose" />

## What Is Debussy For?

Debussy ships three families of pipelines, described in YAML or in Python:

- **Data Ingestion:** BigQuery and relational databases (MySQL, PostgreSQL, SQL Server, SQLite, or any JDBC source through Spark) to the data lakehouse.
- **Data Transformation:** dbt projects.
- **Reverse ETL:** from the lakehouse back to databases (MySQL) and files (Cloud Storage, SFTP).

A pipeline is written once and can run in more than one place:

- **On Apache Airflow 3.4+**, as generated DAGs (we recommend [Cloud Composer 3](https://cloud.google.com/composer) for GCP).
- **Locally, without Airflow**, with the `debussy` command, which validates, plans and runs a pipeline in-process. It supports partial reprocessing (`--only`, `--from`) and resuming a failed run (`--resume`).
- **With no cloud at all**: a local folder stands in for Cloud Storage and a [DuckDB](https://duckdb.org/) file stands in for BigQuery. Handy for development, tests and CI.

Relational sources can be extracted with Spark on Dataproc, or with pandas inside the task itself, which needs no cluster.

### History of Debussy

Debussy evolved out of data engineering work that Dotz's Big Data team began in 2019, and matured with an extensive refactoring in 2021. It is now maintained by the community at [debussy-labs](https://github.com/debussy-labs). Debussy 2.0 is another major refactoring: an orchestrator-neutral core, Airflow 3 support, a local workflow engine in pure Python, and cloud integrations split into optional extras.

The following links give more context on the challenges Debussy addresses:

* [&ldquo;A low code data engineering framework: Debussy&rdquo;](https://www.youtube.com/watch?v=JrzmXqBDKCg)

### Why Debussy?

A tribute to [Claude Debussy](https://en.wikipedia.org/wiki/Claude_Debussy), the French composer seen as the first Impressionist composer and among the most influential of the late 19th and early 20th centuries. The framework acts as a composer, generating (composing) data pipelines (compositions) from templates, hence its name.

<a name="architecture" />

## How Does Debussy Work?

### Semantic model

Debussy borrows its vocabulary from music, so that pipeline structure is easy to reason about:

| Concept | Musical metaphor | What it means in Debussy |
| --- | --- | --- |
| **Composition** | A complete piece | A pipeline configuration: DAG parameters plus the movements to play. It builds one or more DAGs. |
| **Movement** | A self-contained section of a piece | One extraction or transformation unit (for example, one source table), rendered as a task group. |
| **Phrase** | A melodic line within a movement | A sequence of related steps, chained in execution order. |
| **Motif** | A short, recurring musical idea | The smallest reusable building block, such as a BigQuery load or a dbt run. |

Motifs describe their work as orchestrator-neutral tasks (`TaskSpec`): a Python callable, or a named action such as `bigquery.insert_job`. Each orchestrator implements the named actions once: Airflow as operators, the local orchestrator as Python callables. That is what lets the same pipeline run on Airflow or locally.

### Orchestrators, engines and providers

Debussy keeps three things apart:

- **Orchestrator:** where the pipeline is scheduled and run. `airflow` (generated DAGs) and `local` (in-process runs with the `debussy` command).
- **Engine:** what processes the data inside a task. `pandas` (the default, in the base install) and Spark on Dataproc.
- **Provider:** where the data and the credentials live. `gcp` (BigQuery, Cloud Storage, Dataproc, Secret Manager) and `nocloud` (a local folder and a DuckDB file).

The base package (`pip install debussy`) contains the orchestrator-neutral core, the local orchestrator and the `debussy` command. Airflow, each cloud, dbt and the database drivers are extras, so you install only what your platform needs.

### Data architecture principles

The framework's philosophy is to persist¹ the data after each step, so it prioritizes ELT (Extract, Load, Transform) over ETL.

- **Data ingestion** pipelines extract the source data and persist it, untransformed, in the Raw Vault layer as Parquet on every load (duplicating the data when necessary). The files are then loaded into the raw layer of the lakehouse, removing duplicate processing (the data itself may still have duplicates).
- **Reverse ETL** pipelines extract the data from the lakehouse into a Reverse ETL dataset, where it is persisted after the actual transformations. The data is then saved in storage in the format closest to what is sent to the destination: the CSV file sent to an SFTP server, the JSON body of a REST call, or the SQL that inserts the records into another database.
- **Transformation** pipelines run dbt (currently `dbt-bigquery`).

¹ Persisted data can be discarded after some time: for example, after 6 months it can move to cheaper storage, and after 2 years it can be removed from a given layer.

<a name="getting-started" />

## Getting Started

Install Debussy with the extras your pipelines need. A typical Airflow on GCP installation is:

```bash
pip install "debussy[airflow-gcp,dbt]"
```

To try it with no cloud and no Airflow:

```bash
pip install "debussy[nocloud]"
debussy validate pipelines/sales.yaml
debussy plan pipelines/sales.yaml
debussy run pipelines/sales.yaml --logical-date 2026-11-26 --storage-root ./lake --warehouse ./warehouse.duckdb
```

The [`sqlite_sakila_ingestion`](https://github.com/debussy-labs/debussy/tree/main/examples/data_ingestion/sqlite_sakila_ingestion) example ingests a SQLite database this way, and CI runs it on every change.

See the [README](https://github.com/debussy-labs/debussy#readme) for the full list of extras and the `load_dags` loader for Airflow, and the [examples](https://github.com/debussy-labs/debussy/tree/main/examples) for one pipeline of each type.

<a name="links" />

## Useful Links

- [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide)
- [Contributing Guide](https://github.com/debussy-labs/debussy/wiki/Contributing-Guide)
- [Code of Conduct](https://github.com/debussy-labs/debussy/wiki/Code-of-Conduct)
- [Changelog](https://github.com/debussy-labs/debussy/blob/main/CHANGELOG.md) and [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md)
- [GitHub Issues](https://github.com/debussy-labs/debussy/issues) and [Discord](https://discord.gg/FpNX79pY)
