<img src="https://raw.githubusercontent.com/debussy-labs/debussy/main/docs/images/debussy_logo.png" width="200" height="200" alt="Debussy logo" />

## Debussy

1. [What is Debussy?](#what-is-debussy)
2. [What is Debussy for?](#what-is-debussy-for)
3. [How does Debussy work?](#how-does-debussy-work)
4. [Where to go next](#where-to-go-next)

> **New here?** Run your first pipeline with the [quickstart](https://github.com/debussy-labs/debussy/blob/main/docs/quickstart.md), read [why Debussy](Why-Debussy), then the [User's Guide](User's-Guide) and the [examples](https://github.com/debussy-labs/debussy/tree/main/examples).

> These pages describe **Debussy 2.0**: the `debussy` package on PyPI, for Python 3.11.5+ and Airflow 3.4+. The frozen 1.x line (`debussy_concert` and `debussy_airflow`, for Airflow 2) stays on the `1.x` branch. To upgrade, see the [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md).

## What is Debussy?

With the rise of modern data platforms, much time has been spent on tech stacks and new approaches such as the data lakehouse, data mesh and reverse ETL. Even so, data pipelines remain a partially solved problem. Data engineers still struggle to integrate different tools, and they reinvent the wheel each time a new pipeline is needed.

Debussy is a free, open-source, low-code data engineering framework. It is opinionated, easy to use and extensible, and it follows the best practices of object-oriented design and of each underlying tool.

## What is Debussy for?

Debussy generates data pipelines from templates. You describe a pipeline in YAML (or in Python), and Debussy builds it for the orchestrator you run, with data architecture best practices built in.

Debussy keeps three things apart, so a pipeline is written once and runs with any combination your installation supports:

| Axis | Question it answers | Today | Planned |
| --- | --- | --- | --- |
| **Orchestrator** | Who schedules and runs the tasks? | Apache Airflow 3.4+, and a local orchestrator behind the `debussy` command | Prefect, Dagster, Kestra |
| **Engine** | Who processes the data inside a task? | pandas (the default), Spark (on Dataproc or local `spark-submit`), dbt | EMR, polars, Apache Beam |
| **Provider** | Where are the data and the credentials? | Google Cloud, AWS and Azure as the data platform (Cloud Storage, S3, ADLS Gen2), "no cloud" (local folders), the Actian Data Platform, databases and SFTP | Snowflake, Databricks, more databases (Oracle, DB2, Informix) |

The **platform** (the cloud the buckets live on) and the **warehouse** the tables, loads and queries run on (BigQuery, Actian or DuckDB) are choices of the [environment](Environment-and-data-layers), so the same pipeline runs on BigQuery on Google Cloud, on Actian on AWS or Azure, and on DuckDB on a laptop.

Debussy ships three types of pipelines:

- **Data ingestion**: from BigQuery or a relational database to the warehouse, with pandas or Spark. MySQL, PostgreSQL, SQL Server, SQLite and Ingres (Actian X, Vector, the Actian Data Platform) are tested; other SQLAlchemy databases run on pandas.
- **Data transformation**: dbt projects.
- **Reverse ETL**: from the warehouse back to a database (MySQL, PostgreSQL, SQL Server, SQLite; with pandas, in batches, or with Spark) or to files (Cloud Storage, S3, ADLS, SFTP, a local path; Azure Blob Storage on Airflow).

### Who uses Debussy

```mermaid
flowchart LR
  eng["👩‍💻<br/><b>Data engineer</b>"]
  plat["🏗️<br/><b>Platform owner</b>"]
  sched["⏰<br/><b>Scheduler</b><br/><small>Airflow, cron, CI</small>"]
  contrib["🤝<br/><b>Contributor</b>"]

  subgraph debussy["🎼 Debussy"]
    direction TB
    uc1(["✍️ Write a pipeline<br/><small>YAML or Python</small>"])
    uc2(["🔍 Check and preview it<br/><small>validate, plan</small>"])
    uc3(["▶️ Run it<br/><small>debussy run, Airflow DAG</small>"])
    uc4(["🔁 Test or reprocess<br/><small>--only, --from, --resume</small>"])
    uc5(["☁️ Describe the data platform<br/><small>init, env check, env create</small>"])
    uc6(["⬆️ Upgrade from 1.x<br/><small>migrate</small>"])
    uc7(["🧩 Add a provider, engine<br/>or pipeline type"])
  end

  eng --- uc1
  eng --- uc2
  eng --- uc4
  eng --- uc6
  plat --- uc6
  plat --- uc5
  sched --- uc3
  contrib --- uc7

  classDef actor fill:#eef2ff,stroke:#4f46e5,stroke-width:2px,color:#1e1b4b
  classDef usecase fill:#ffffff,stroke:#94a3b8,color:#0f172a
  class eng,plat,sched,contrib actor
  class uc1,uc2,uc3,uc4,uc5,uc6,uc7 usecase
  style debussy fill:none,stroke:#6366f1,stroke-dasharray:4 4,color:#6366f1
```

- **Data engineers** write pipelines, check them and run or reprocess them: see the [User's Guide](User's-Guide) and the [Quickstart](https://github.com/debussy-labs/debussy/blob/main/docs/quickstart.md). Those coming from 1.x start with the [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md).
- **Platform owners** describe the cloud, the warehouse and the layers once, in the [environment file](Environment-and-data-layers).
- **Schedulers** (Airflow, cron, CI) run the pipelines on a schedule: see [deploying to Airflow](User's-Guide#deploying-to-airflow) or `debussy run` in [local runs](https://github.com/debussy-labs/debussy/blob/main/docs/local.md).
- **Contributors** add providers, engines and pipeline types: see the [Contributing Guide](Contributing-Guide).

### History of Debussy

Debussy evolved out of data engineering work that the Dotz Big Data team began in 2019. In 2021 it matured with new features and an extensive refactoring, and it became the way every data team at Dotz built pipelines, with a dramatic improvement in delivery time and cost.

Debussy 2.0 renames the project to `debussy`, moves to Airflow 3, makes Airflow and every cloud SDK optional, adds a local orchestrator that runs pipelines without Airflow, makes the cloud and the warehouse choices of the environment instead of always Google Cloud and BigQuery, and adds the Spark engine, Actian and `debussy migrate` for 1.x pipelines.

### Why "Debussy"?

A tribute to [Claude Debussy](https://en.wikipedia.org/wiki/Claude_Debussy), the French composer, seen as the first Impressionist composer and among the most influential composers of the late 19th and early 20th centuries. The framework acts as a composer: it generates (composes) data pipelines, called compositions, from templates.

## How does Debussy work?

### Philosophy

Debussy persists¹ the data after each step, so it favours ELT (extract, load, transform) over ETL. It is opinionated about where the data lives: the **TRACER** layer model (Transient, Raw, Clean, Enhanced, Reverse ETL), which every environment declares. [Environment and data layers](Environment-and-data-layers) describes each layer and its keys.

- **Data ingestion** extracts the source data and writes it, unchanged, to the **raw vault** (the storage side of the Raw layer) as Parquet each time it is loaded (duplicating data when needed). Only the adjustments the Parquet format requires are made. The files are then loaded into the **raw tables** in the warehouse, without the duplicated processing (the data may still have duplicates). Every row gets metadata columns: the load window, the logical date, the ingestion time and an MD5 `_hash_key` of the row.
- **Reverse ETL** extracts data from the warehouse into the reverse ETL dataset, where it is persisted after the transformations. It is then written to storage in the format closest to what the destination receives: the CSV file sent to an SFTP server, the JSON body of a REST call, or the SQL that inserts the records into another database.
- **Data transformation** runs dbt projects (`dbt-bigquery` or `dbt-duckdb`), which build the Clean and Enhanced layers.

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
    env["Environment<br/>platform, warehouse, TRACER layers"]

    subgraph core["Core"]
        model["Semantic model<br/>composition → movement → phrase → motif<br/>no orchestrator, engine or cloud code"]
        actions["Named actions with plain params<br/>warehouse.create_table, warehouse.load,<br/>warehouse.query, warehouse.extract,<br/>rdbms.to_storage, storage.to_rdbms, storage.to_storage..."]
        model --> actions
    end

    subgraph airflow["Orchestrator: Airflow"]
        provider_op["Provider operators<br/>BigQuery, Dataproc, storage transfers,<br/>declared by each provider in its airflow.py"]
        own_op["Debussy operators on provider hooks<br/>RdbmsToStorage, StorageToRdbms, StorageToStorage"]
        fallback["DebussyActionOperator<br/>fallback when a provider is missing or declares<br/>no operators (DuckDB, Actian): runs the local function in the task"]
    end

    subgraph local["Orchestrator: local"]
        local_fn["debussy run<br/>calls plain Python functions<br/>from the providers and engines"]
    end

    subgraph runtime["Inside each task"]
    direction LR
    subgraph engines["Engine"]
        pandas["pandas<br/>RDBMS extraction (default)<br/>and reverse ETL loads"]
        spark["Spark<br/>RDBMS extraction and loads<br/>Dataproc or local spark-submit"]
        dbt["dbt<br/>transformations"]
    end

    subgraph providers["Provider"]
        warehouses["Warehouses<br/>BigQuery, Actian, DuckDB"]
        clouds["Platforms<br/>Google Cloud, AWS, Azure:<br/>storage, credentials, Spark runners"]
        nocloud["No cloud<br/>a local folder for storage"]
        files["Other clouds and SFTP<br/>reverse ETL destinations"]
        dbs["Databases<br/>MySQL, PostgreSQL, SQL Server,<br/>SQLite, Ingres"]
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

Not every combination exists yet: dbt runs on BigQuery and DuckDB, Azure Blob Storage is an Airflow-only destination, Spark runs on Dataproc or locally (EMR is next), and DuckDB on Airflow runs in the task with the fallback operator, so keep it for development (see the [local runs guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md)).

Debussy 2.0 is a single package, [`debussy`](https://github.com/debussy-labs/debussy). The former `debussy_airflow` library is no longer needed: its operators and hooks now live in `debussy.orchestrator.airflow` and in the Airflow side of each provider. The core imports no orchestrator, engine or cloud SDK, and the orchestrators and pipelines import no provider package: each provider declares what it offers, and the orchestrators read those declarations. Each orchestrator, cloud and database driver is an [extra](User's-Guide#installation), so you install only what your platform uses.

Contributors: the [Contributing Guide](Contributing-Guide#code-structure) has the package tree, where to add a pipeline, an action, a cloud, an engine or a warehouse, and the code layout rules.

In more detail: [docs/architecture.md](https://github.com/debussy-labs/debussy/blob/main/docs/architecture.md) draws the packages, the semantic model, the environment and how a pipeline is built and run, and the [Architecture Decision Records](https://github.com/debussy-labs/debussy/tree/main/docs/adr) explain why Debussy is built this way.

## Where to go next

- [Quickstart](https://github.com/debussy-labs/debussy/blob/main/docs/quickstart.md): your first pipeline, locally, in a few minutes.
- [Why Debussy](Why-Debussy): what it solves, and how it compares with orchestrators, ELT tools, CDC and LLMs.
- [Integrations](Integrations): every orchestrator, engine, platform, warehouse, source and destination, and what is planned.
- [User's Guide](User's-Guide): install Debussy, define an environment and a pipeline, run it on Airflow or locally.
- [Environment and data layers](Environment-and-data-layers): the environment file, the platform, every key, and the TRACER layers.
- [Testing](https://github.com/debussy-labs/debussy/blob/main/docs/testing.md): what CI runs, and how to test a branch by hand.
- [Contributing Guide](Contributing-Guide): set up a development environment, run the tests and open a pull request.
- [Architecture](https://github.com/debussy-labs/debussy/blob/main/docs/architecture.md) and [decision records](https://github.com/debussy-labs/debussy/tree/main/docs/adr): how Debussy is built, and why.
- [Examples](https://github.com/debussy-labs/debussy/tree/main/examples): every pipeline type, ready to adapt, with [an index](https://github.com/debussy-labs/debussy/blob/main/examples/README.md).
- [Changelog](https://github.com/debussy-labs/debussy/blob/main/CHANGELOG.md) and [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md), for upgrades from 1.x.
- [Code of Conduct](Code-of-Conduct).
