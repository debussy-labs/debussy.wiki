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
| **Provider** | Where are the data and the credentials? | Google Cloud (Cloud Storage, BigQuery, Dataproc, Secret Manager), and "no cloud" (a local folder and a DuckDB file) | AWS, Azure, and warehouses such as Snowflake, Databricks and Actian |

The **warehouse** the tables, loads and queries run on (BigQuery or DuckDB today) is a choice of the [environment](Environment-and-data-layers), so the same pipeline runs on BigQuery in production and on DuckDB on a laptop.

Debussy ships three types of pipelines:

- **Data ingestion**: from BigQuery or a relational database to the warehouse. MySQL, PostgreSQL and SQL Server run on pandas or Spark (Dataproc); SQLite and any other SQLAlchemy database run on pandas.
- **Data transformation**: dbt projects.
- **Reverse ETL**: from the warehouse back to a database (MySQL, PostgreSQL, SQL Server, SQLite) or to files (Cloud Storage, SFTP, a local path; S3 and Azure Storage on Airflow).

### History of Debussy

Debussy evolved out of data engineering work that the Dotz Big Data team began in 2019. In 2021 it matured with new features and an extensive refactoring, and it became the way every data team at Dotz built pipelines, with a dramatic improvement in delivery time and cost.

Debussy 2.0 renames the project to `debussy`, moves to Airflow 3, makes Airflow and every cloud SDK optional, adds a local orchestrator that runs pipelines without Airflow, and makes the warehouse a choice of the environment instead of always BigQuery.

### Why "Debussy"?

A tribute to [Claude Debussy](https://en.wikipedia.org/wiki/Claude_Debussy), the French composer, seen as the first Impressionist composer and among the most influential composers of the late 19th and early 20th centuries. The framework acts as a composer: it generates (composes) data pipelines, called compositions, from templates.

## How does Debussy work?

### Philosophy

Debussy persists¹ the data after each step, so it favours ELT (extract, load, transform) over ETL. It is opinionated about where the data lives: the **TRACER** layer model (Transient, Raw, Clean, Enhanced, Reverse ETL), which every environment declares. [Environment and data layers](Environment-and-data-layers) describes each layer and its keys.

- **Data ingestion** extracts the source data and writes it, unchanged, to the **raw vault** (the storage side of the Raw layer) as Parquet each time it is loaded (duplicating data when needed). Only the adjustments the Parquet format requires are made. The files are then loaded into the **raw tables** in the warehouse, without the duplicated processing (the data may still have duplicates). Every row gets metadata columns: the load window, the logical date, the ingestion time and an MD5 `_hash_key` of the row.
- **Reverse ETL** extracts data from the warehouse into the reverse ETL dataset, where it is persisted after the transformations. It is then written to storage in the format closest to what the destination receives: the CSV file sent to an SFTP server, the JSON body of a REST call, or the SQL that inserts the records into another database.
- **Data transformation** runs dbt projects (`dbt-bigquery`), which build the Clean and Enhanced layers.

¹ Persisted data can be discarded later. For example, after 6 months it can move to cheaper storage, and after 2 years it can be removed from a layer.

### Semantic model

Debussy borrows its vocabulary from music, so the structure of a pipeline is easy to reason about:

| Concept | In music | In Debussy |
| --- | --- | --- |
| **Composition** | A complete piece | A whole pipeline (a DAG in Airflow) |
| **Movement** | A self-contained section of a piece | A major part of a pipeline, such as the ingestion of one table (a task group in Airflow) |
| **Phrase** | A unit with a complete sense of its own | A logical step of a movement, such as source to raw vault (a task group in Airflow) |
| **Motif** | A short recurring idea | The smallest unit: one task, or a few cohesive tasks, doing one operation, such as a warehouse load |

Motifs describe their work as orchestrator-neutral tasks: a Python callable, or a named action such as `warehouse.load`. Each orchestrator decides how to run them, and the environment's warehouse decides what a `warehouse.*` action runs on. The Airflow orchestrator turns them into operators; the local orchestrator runs them in-process.

### Architecture

The diagram shows how a pipeline goes from its config to running tasks. Each orchestrator turns the motifs' named actions into its own tasks, the engine processes the data inside a task, and the provider is where the data and the credentials are:

```mermaid
flowchart TB
    config["Pipeline config<br/>YAML or Python"]
    env["Environment<br/>providers, warehouse, TRACER layers"]

    subgraph core["Core"]
        model["Semantic model<br/>composition → movement → phrase → motif<br/>no orchestrator, engine or cloud code"]
        actions["Named actions with plain params<br/>warehouse.create_table, warehouse.load,<br/>warehouse.query, warehouse.extract,<br/>rdbms.to_storage, storage.to_rdbms, storage.to_storage..."]
        model --> actions
    end

    subgraph airflow["Orchestrator: Airflow"]
        provider_op["Provider operators<br/>BigQuery, Dataproc, GCS transfers,<br/>declared by each provider in provider/*/airflow.py"]
        own_op["Debussy operators on provider hooks<br/>RdbmsToStorage, StorageToRdbms, StorageToStorage"]
        fallback["DebussyActionOperator<br/>fallback when a provider is missing or declares<br/>no operators (DuckDB): runs the local function in the task"]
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
        warehouses["Warehouses<br/>BigQuery, DuckDB"]
        gcp["Google Cloud<br/>Cloud Storage, Dataproc,<br/>Secret Manager"]
        nocloud["No cloud<br/>a local folder for storage"]
        files["S3, Azure Storage, SFTP<br/>reverse ETL destinations"]
        dbs["Databases<br/>MySQL, PostgreSQL,<br/>SQL Server, SQLite"]
    end
    end

    config --> model
    env --> model
    actions --> airflow
    actions --> local
    fallback -.-> local_fn
    airflow --> runtime
    local --> runtime
```

Not every combination exists yet: dbt runs on Airflow only, S3 and Azure Storage are Airflow-only destinations, and DuckDB on Airflow runs in the task with the fallback operator, so keep it for development (see the [local runs guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md)).

Debussy 2.0 is a single package, [`debussy`](https://github.com/debussy-labs/debussy). The former `debussy_airflow` library is no longer needed: its operators and hooks now live in `debussy.orchestrator.airflow` and in the Airflow side of each provider. The core imports no orchestrator, engine or cloud SDK, and the orchestrators and pipelines import no provider package: each provider declares what it offers, and the orchestrators read those declarations. Each orchestrator, cloud and database driver is an [extra](User's-Guide#installation), so you install only what your platform uses.

#### What lives where

```
debussy/
├── __init__.py
├── __main__.py         # python -m debussy
├── cli/                # the debussy command: init, env, plan, validate and run
│                       # (pipelines.py, environment.py)
├── core/               # imports no orchestrator, engine or cloud SDK
│   ├── model/          #   the semantic model: composition, movement, phrase, motif
│   ├── contracts/      #   what orchestrators and providers implement:
│   │   ├── tasks/      #     TaskSpec, RunContext, ActionRegistry, each task's doc_md
│   │   ├── actions/    #     the named actions and their params: warehouse, spark,
│   │   │               #     storage, rdbms, credentials, dbt
│   │   ├── table.py    #     the neutral table definition the warehouse actions take
│   │   └── workflow.py #     the workflow service an orchestrator implements, build_workflow
│   ├── config/         #   the environment (providers, warehouse, TRACER layers, engines;
│   │                   #   the flat layout of earlier versions; debussy init), the
│   │                   #   composition config, and finding and loading pipeline YAML
│   ├── lifecycle.py    #   the start and end of every pipeline (debussy.begin, debussy.noop)
│   └── local.py        #   the folders of local runs (.debussy/local)
├── engine/             # processing engines
│   ├── pandas/         #   runs inside the task (base install): RDBMS extraction to
│   │                   #   Parquet, and files loaded into databases by the reverse ETL
│   └── spark/          #   Spark jobs a runner runs (Dataproc, local spark-submit); declares
│                       #   its engines.spark section and its debussy init questions
├── orchestrator/       # where the pipelines run
│   ├── airflow/        #   no cloud-specific code (extra: airflow); load_dags
│   │   ├── dag/        #     how a pipeline becomes a DAG: service, loader, run_dates
│   │   ├── tasks/      #     how a TaskSpec becomes an operator: build, actions (the
│   │   │               #     action table), fallback (DebussyActionOperator)
│   │   └── operators/  #     Debussy's own operators: lifecycle, rdbms, storage,
│   │                   #     credentials, connections, storages, dbt
│   └── local/          #   in-process runs, used by the debussy command (base install)
├── pipeline/           # the pipelines Debussy ships, one package per pipeline type, with
│   │                   # a folder only where a level has more than one module
│   ├── data_ingestion/ #   BigQuery and RDBMS sources to the warehouse: composition/,
│   │                   #   config/, movement.py, phrase/, motif/, protocols.py
│   ├── data_transformation/  # dbt: composition.py, config.py, movement.py, phrase.py...
│   └── reverse_etl/    #   from the warehouse back to databases and files
└── provider/           # where the data and the credentials are, one package per cloud
    ├── __init__.py     #   PROVIDER_PACKAGES, and what each package may declare
    ├── connections.py  #   a connection's settings for local runs: a secret or DEBUSSY__CONNECTION__<ID>
    ├── resources.py    #   debussy env check / create: the environment's buckets and schemas
    ├── secrets.py      #   read a connection secret: env:, file: or a cloud secret
    ├── storage.py      #   read and write files in a local folder or cloud storage
    ├── warehouses.py   #   collects the WAREHOUSES of every provider; how to add one
    ├── gcp/            #   credentials, BigQuery (bigquery/: client, jobs, warehouse),
    │                   #   Dataproc (dataproc/: client, cluster_runner, serverless_runner,
    │                   #   connector), Cloud Storage, Secret Manager (extra: gcp);
    │                   #   gcp/airflow.py is its Airflow side: operators,
    │                   #   action table, GCSHook (extra: airflow-gcp)
    ├── aws/, azure/    #   only their Airflow side so far: S3, Blob Storage, Data Lake
    ├── sftp/           #   SFTP with paramiko; sftp/airflow.py uses the SFTP provider
    └── nocloud/        #   a local folder for cloud storage and a DuckDB file for the
                        #   warehouse (duckdb/: warehouse, connection, tables, jobs;
                        #   extra: nocloud)
```

#### Where to add things

- A pipeline type or a motif goes in `pipeline/`, one package per pipeline type (see [Code layout rules](Contributing-Guide#code-layout-rules)). Motifs describe their work as `TaskSpec` objects (`debussy.core.contracts.tasks`): a Python callable, or a named action such as `warehouse.load`. Each family of actions has a contract module in `debussy.core.contracts.actions` (`warehouse`, `spark`, `storage`, `rdbms`, `credentials`, `dbt`) with the action names and their params; a new pipeline type is registered in `COMPOSITION_TYPES` (`debussy/pipeline/__init__.py`). Motifs that emit neutral actions have neutral names (`LoadStorageToTableMotif`, `CreateTableMotif`, `WarehouseQueryMotif`...).
- A new family of actions gets its contract module in `core/contracts/actions/`. A named action is implemented once per orchestrator: locally as a callable, usually from a provider (`LOCAL_ACTIONS` in the provider package, collected by `orchestrator/local/actions.py`), and on Airflow as an operator. A cloud action's operator is declared in the Airflow side of its provider (`provider/<cloud>/airflow.py`: `OPERATOR_ACTIONS` and `FACTORIES`), which `orchestrator/airflow/tasks/actions.py` collects; cloud-neutral actions are declared there directly, with their operators in `orchestrator/airflow/operators/`.
- A cloud goes in `provider/<cloud>/` with its extra, and in `PROVIDER_PACKAGES`: the local functions use the cloud's client libraries, and `provider/<cloud>/airflow.py`, the only module of the package that imports Airflow, holds its operators and hooks. Its `BUCKETS` declaration lets `debussy env` check and create its buckets, and `INIT`, `STORAGE_SCHEMES` and `WAREHOUSE_VARIABLES` give its `debussy init` questions, its storage URI scheme and its warehouse settings, so the core names no provider.
- An engine goes in `engine/<engine>/`. An engine that runs outside the task, on a runner, is listed in `ENGINE_PACKAGES` (`debussy/engine/__init__.py`) and declares its `engines.<name>` section (`ENVIRONMENT`) and its `debussy init` questions (`INIT`); the providers declare its runners (Spark: `SPARK_RUNNERS`). The core names no engine.
- A warehouse implements the five `warehouse.*` actions of `debussy.core.contracts.actions.warehouse` in `provider/<x>/<product>/warehouse.py` (BigQuery in `provider/gcp/bigquery/warehouse.py`), declared in the provider's `WAREHOUSES` (and, for its Airflow operators, `AIRFLOW_WAREHOUSES` in `provider/<x>/airflow.py`). It may also define `schema_exists` and `create_schema` for `debussy env`. A cloud's warehouse goes in that cloud's provider (Redshift in `provider/aws/redshift/`), a cloud-agnostic one in a provider of its own (`provider/snowflake/`). `debussy.provider.warehouses` explains the steps. Without Airflow operators, its actions run in the task with `DebussyActionOperator`.
- On Airflow, a cloud action whose provider is not installed (or with `DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS=false`) runs its local function inside the task (`DebussyActionOperator`), with the Airflow connection's credentials and a warning; it needs the cloud's client libraries (`gcp`) and loses deferrable mode, job links, job cancellation and OpenLineage.

## Where to go next

- [User's Guide](User's-Guide): install Debussy, define an environment and a pipeline, run it on Airflow or locally.
- [Environment and data layers](Environment-and-data-layers): the environment file, every key, and the TRACER layers.
- [Contributing Guide](Contributing-Guide): set up a development environment, run the tests and open a pull request.
- [Examples](https://github.com/debussy-labs/debussy/tree/main/examples): every pipeline type, ready to adapt.
- [Changelog](https://github.com/debussy-labs/debussy/blob/main/CHANGELOG.md) and [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md), for upgrades from 1.x.
- [Code of Conduct](Code-of-Conduct).
