<img src="https://raw.githubusercontent.com/debussy-labs/debussy/main/docs/images/debussy_logo.png" width="200" height="200" alt="Debussy logo" />

## Debussy

1. [What is Debussy?](#what-is-debussy)
2. [What is Debussy for?](#what-is-debussy-for)
3. [How does Debussy work?](#how-does-debussy-work)
4. [Where to go next](#where-to-go-next)

> These pages describe **Debussy 2.0**: the `debussy` package on PyPI, for Python 3.11+ and Airflow 3.4+. The frozen 1.x line (`debussy_concert` and `debussy_airflow`, for Airflow 2) stays on the `1.x` branch. To upgrade, see the [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md).

## What is Debussy?

With the rise of modern data platforms, much time has been spent on tech stacks and new approaches such as the data lakehouse, data mesh and reverse ETL. Even so, data pipelines remain a partially solved problem. Data engineers still struggle to integrate different tools, and they reinvent the wheel each time a new pipeline is needed.

Debussy is a free, open-source, low-code data engineering framework. It is opinionated, easy to use and extensible, and it follows the best practices of object-oriented design and of each underlying tool.

## What is Debussy for?

Debussy generates data pipelines from templates. You describe a pipeline in YAML (or in Python), and Debussy builds it for the orchestrator you run, with data architecture best practices built in.

Debussy keeps three things apart, so a pipeline is written once and runs with any combination your installation supports:

| Axis | Question it answers | Today | Planned |
| --- | --- | --- | --- |
| **Orchestrator** | Who schedules and runs the tasks? | Apache Airflow 3.4+, and a local orchestrator behind the `debussy` command | Prefect, Dagster, Kestra |
| **Engine** | Who processes the data inside a task? | pandas (the default for RDBMS ingestion), Spark on Dataproc, dbt | polars, Apache Beam |
| **Provider** | Where are the data and the credentials? | Google Cloud (Cloud Storage, BigQuery, Dataproc, Secret Manager), and "no cloud" (a local folder and a DuckDB file) | AWS, Azure |

Debussy ships three types of pipelines:

- **Data ingestion**: from BigQuery or a relational database to the data lakehouse. MySQL, PostgreSQL and SQL Server run on pandas or Spark (Dataproc); SQLite and any other SQLAlchemy database run on pandas.
- **Data transformation**: dbt projects.
- **Reverse ETL**: from the lakehouse back to a database (MySQL) or to files (Cloud Storage, SFTP).

### History of Debussy

Debussy evolved out of data engineering work that the Dotz Big Data team began in 2019. In 2021 it matured with new features and an extensive refactoring, and it became the way every data team at Dotz built pipelines, with a dramatic improvement in delivery time and cost.

Debussy 2.0 renames the project to `debussy`, moves to Airflow 3, makes Airflow and every cloud SDK optional, and adds a local orchestrator that runs pipelines without Airflow.

### Why "Debussy"?

A tribute to [Claude Debussy](https://en.wikipedia.org/wiki/Claude_Debussy), the French composer, seen as the first Impressionist composer and among the most influential composers of the late 19th and early 20th centuries. The framework acts as a composer: it generates (composes) data pipelines, called compositions, from templates.

## How does Debussy work?

### Philosophy

Debussy persists¹ the data after each step, so it favours ELT (extract, load, transform) over ETL.

- **Data ingestion** extracts the source data and writes it, unchanged, to the **raw vault** layer as Parquet each time it is loaded (duplicating data when needed). Only the adjustments the Parquet format requires are made. The files are then loaded into the **raw** layer, without the duplicated processing (the data may still have duplicates). Every row gets metadata columns: the load window, the logical date, the ingestion time and an MD5 `_hash_key` of the row.
- **Reverse ETL** extracts data from the lakehouse into the reverse ETL dataset, where it is persisted after the transformations. It is then written to storage in the format closest to what the destination receives: the CSV file sent to an SFTP server, the JSON body of a REST call, or the SQL that inserts the records into another database.
- **Data transformation** runs dbt projects (`dbt-bigquery`).

¹ Persisted data can be discarded later. For example, after 6 months it can move to cheaper storage, and after 2 years it can be removed from a layer.

### Semantic model

Debussy borrows its vocabulary from music, so the structure of a pipeline is easy to reason about:

| Concept | In music | In Debussy |
| --- | --- | --- |
| **Composition** | A complete piece | A whole pipeline (a DAG in Airflow) |
| **Movement** | A self-contained section of a piece | A major part of a pipeline, such as the ingestion of one table (a task group in Airflow) |
| **Phrase** | A unit with a complete sense of its own | A logical step of a movement, such as source to raw vault (a task group in Airflow) |
| **Motif** | A short recurring idea | The smallest unit: one task, or a few cohesive tasks, doing one operation, such as a BigQuery load |

Motifs describe their work as orchestrator-neutral tasks: a Python callable, or a named action such as `bigquery.insert_job`. Each orchestrator decides how to run them. The Airflow orchestrator turns them into operators; the local orchestrator runs them in-process.

### Architecture

The diagram shows how a pipeline goes from its config to running tasks. Each orchestrator turns the motifs' named actions into its own tasks, the engine processes the data inside a task, and the provider is where the data and the credentials are:

```mermaid
flowchart TB
    config["Pipeline config<br/>YAML or Python"]

    subgraph core["Core"]
        model["Semantic model<br/>composition → movement → phrase → motif<br/>no orchestrator, engine or cloud code"]
        actions["Named actions with plain params<br/>bigquery.insert_job, rdbms.to_storage,<br/>storage.to_rdbms, storage.to_storage..."]
        model --> actions
    end

    subgraph airflow["Orchestrator: Airflow"]
        provider_op["Provider operators<br/>BigQuery, Dataproc, GCS transfers,<br/>declared per cloud in provider/*/airflow.py"]
        own_op["Debussy operators on provider hooks<br/>RdbmsToStorage, StorageToRdbms, StorageToStorage"]
        fallback["DebussyActionOperator<br/>fallback when a provider is missing:<br/>runs the local function in the task"]
    end

    subgraph local["Orchestrator: local"]
        local_fn["debussy run<br/>calls plain Python functions<br/>from the providers and engines"]
    end

    subgraph runtime["Inside each task"]
    direction LR
    subgraph engines["Engine"]
        pandas["pandas<br/>RDBMS extraction (default)<br/>and reverse ETL loads"]
        spark["Spark on Dataproc<br/>RDBMS extraction<br/>with dataproc_config"]
        dbt["dbt<br/>transformations"]
    end

    subgraph providers["Provider"]
        gcp["Google Cloud<br/>BigQuery, Cloud Storage,<br/>Dataproc, Secret Manager"]
        nocloud["No cloud<br/>a local folder and a DuckDB file"]
        files["S3, Azure Storage, SFTP<br/>reverse ETL destinations"]
        dbs["Databases<br/>MySQL, PostgreSQL,<br/>SQL Server, SQLite"]
    end
    end

    config --> model
    actions --> airflow
    actions --> local
    fallback -.-> local_fn
    airflow --> runtime
    local --> runtime
```

Not every combination exists yet: dbt runs on Airflow only, S3 and Azure Storage are Airflow-only destinations, and the no-cloud provider is for local runs (see the [local runs guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md)).

Debussy 2.0 is a single package, [`debussy`](https://github.com/debussy-labs/debussy). The former `debussy_airflow` library is no longer needed: its operators and hooks now live in `debussy.orchestrator.airflow`.

```
debussy/
├── cli.py          # the debussy command: validate, plan and run
├── core/           # semantic model, orchestrator-neutral task contract, pipeline loading
├── engine/         # processing engines that run inside a task (pandas)
├── orchestrator/   # airflow (DAGs, extra: airflow) and local (in-process runs)
├── pipeline/       # the shipped pipelines: data_ingestion, data_transformation, reverse_etl
└── provider/       # gcp (extra: gcp), nocloud (extra: nocloud), secrets and storage
```

The core imports no orchestrator, engine or cloud SDK. Each orchestrator, cloud and database driver is an [extra](User's-Guide#installation), so you install only what your platform uses. The [README](https://github.com/debussy-labs/debussy#project-structure) explains what lives where in more detail.

## Where to go next

- [User's Guide](User's-Guide): install Debussy, define an environment and a pipeline, run it on Airflow or locally.
- [Contributing Guide](Contributing-Guide): set up a development environment, run the tests and open a pull request.
- [Examples](https://github.com/debussy-labs/debussy/tree/main/examples): every pipeline type, ready to adapt.
- [Changelog](https://github.com/debussy-labs/debussy/blob/main/CHANGELOG.md) and [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md), for upgrades from 1.x.
- [Code of Conduct](Code-of-Conduct).
