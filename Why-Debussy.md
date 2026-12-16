# Why Debussy?

Every data team builds the same things: extract a table, keep its history, load it into the warehouse, transform it, send results back to the systems that need them. Most teams build them again for every pipeline, or build an in-house framework that only they use. Debussy is that framework, built in the open: you describe *what* a pipeline does in a short YAML file, and Debussy builds and runs *how*, with data architecture and software engineering practices built in.

## The cost of building every pipeline from scratch

In data engineering, teams keep reinventing the wheel. Orchestrators ([Apache Airflow](https://airflow.apache.org/), [Prefect](https://www.prefect.io/), [Dagster](https://dagster.io/)) and processing engines ([Apache Spark](https://spark.apache.org/), [Apache Beam](https://beam.apache.org/), [pandas](https://pandas.pydata.org/)) abound, yet each new pipeline still tends to become a project of its own, like building a web application without a framework such as [Django](https://www.djangoproject.com/) or [Flask](https://palletsprojects.com/p/flask/). The same extraction, partitioning, loading and credential code is written again, a little differently each time, and the practices software engineering takes for granted are rarely applied to it.

Worse, these tools share core concepts but use very different syntaxes and features, so pipelines written for one are hard to move to another: an orchestrator upgrade or a new cloud means rewriting all of them. Adopting a tool also does not give you a sound data architecture (data modeling, layers, history, lifecycle). Most companies end up with an in-house framework to fill the gap, and miss the chance to share the work and the practices with others.

Debussy applies those practices to the pipelines themselves:

| Principle | Without a framework | With Debussy |
| --- | --- | --- |
| **[DRY](https://en.wikipedia.org/wiki/Don%27t_repeat_yourself)** (don't repeat yourself) | Each pipeline copies the extraction, load and partitioning code, and a bug fix has to be found and fixed in every copy. | One template per pipeline type. A pipeline is its values; a fix in the template fixes every pipeline. |
| **[KISS](https://en.wikipedia.org/wiki/KISS_principle)** (keep it simple) | Business logic, orchestration and plumbing are mixed in the same DAG file. | A pipeline is a short YAML file a reviewer reads in a minute. The complexity lives once, in tested code. |
| **[YAGNI](https://en.wikipedia.org/wiki/You_aren%27t_gonna_need_it)** (you aren't gonna need it) | Pipelines carry every dependency and option "just in case". | The core has no orchestrator, engine or cloud SDK; each one is an extra you install when you need it. |
| **[SOLID](https://en.wikipedia.org/wiki/SOLID)** | One large script does everything, and adding a database or a cloud means editing it. | <ul><li><b>S</b>ingle responsibility: each motif does one operation.</li><li><b>O</b>pen/closed: a warehouse, cloud or orchestrator is added by implementing a small contract, with no change to the core.</li><li><b>L</b>iskov substitution: any warehouse can stand in for another.</li><li><b>I</b>nterface segregation: each family of actions has its own contract.</li><li><b>D</b>ependency inversion: the core depends on those contracts, never on an orchestrator, engine or cloud SDK.</li></ul> |
| **Separation of concerns** | The DAG knows the orchestrator, the engine and the cloud at once. | Orchestrator (who runs the tasks), engine (who processes the data) and provider (where the data is) are independent choices; the pipeline names none of them. |
| **Layered architecture** ([TRACER](Environment-and-data-layers#the-tracer-layer-model)) | Each pipeline decides where its data goes. Raw and curated data mix in the same datasets, an overwrite loses history, nobody knows which table to trust, and a bug in a transformation cannot be replayed from the source data. | <ul><li><b>T</b>ransient: data as it arrives, before any change.</li><li><b>R</b>aw: the data in a uniform format, with load metadata, kept in full in the raw vault so any table can be rebuilt.</li><li><b>C</b>lean: quality checks, deduplication and validation.</li><li><b>E</b>nhanced: business rules and models, ready for consumption.</li><li><b>R</b>everse ETL: results delivered back to operational systems.</li></ul> |

The result is the same as with any good framework: less code per pipeline, pipelines that look and behave alike, and best practices that every new pipeline gets for free.

### Why layers matter

A data platform is only as trustworthy as the path its data takes. When each layer has one responsibility and a defined behavior (what it accepts, what it keeps, who may write to it), every table has a known origin and a known level of quality: analysts know which tables to trust, engineers know where a fix belongs, and any downstream table can be rebuilt from the raw history after a bug or a change of rules. Without layers, each pipeline invents its own conventions, and the platform becomes a set of one-off datasets nobody dares to delete.

TRACER is not new theory. It condenses market practices proven in production at several companies, and draws on reference methodologies: [Data Vault modeling](https://en.wikipedia.org/wiki/Data_vault_modeling) (a raw layer that keeps the full, auditable history of every source), [dimensional modeling](https://en.wikipedia.org/wiki/Dimensional_modeling) (models built for consumption, in the enhanced layer), and the [medallion architecture](https://en.wikipedia.org/wiki/Lakehouse) of data lakehouses (bronze, silver and gold, close to Raw, Clean and Enhanced; as in a lakehouse's bronze layer, Debussy's raw vault keeps the data in an open big data file format, [Apache Parquet](https://parquet.apache.org/), so any engine can read it, not only the warehouse). It adds what those leave implicit: a transient layer for data as it lands, and an outbound layer for reverse ETL. Debussy declares every layer in the [environment file](Environment-and-data-layers), so all pipelines, shipped or your own, share the same places.

## Compared with other tools

The rest of this page compares Debussy with what teams usually reach for instead, and says honestly when the other tool is the better choice. Many of them work together with Debussy rather than against it.

1. [Why not just an orchestrator?](#why-not-just-an-orchestrator)
2. [Why not an ELT tool or service?](#why-not-an-elt-tool-or-service)
3. [Why not CDC?](#why-not-cdc)
4. [Why not an LLM writing the pipelines?](#why-not-an-llm-writing-the-pipelines)
5. [Why not dbt or SQLMesh alone?](#why-not-dbt-or-sqlmesh-alone)
6. [Why not our own framework?](#why-not-our-own-framework)
7. [When Debussy is not the right tool](#when-debussy-is-not-the-right-tool)

## Why not just an orchestrator?

Apache Airflow, Prefect, Dagster, Kestra, among others, schedule tasks, retry them, and show what ran. They are general-purpose: they do not know what a good ingestion looks like. Each new pipeline is a new DAG written by hand, with its own way of naming tables, partitioning files, handling credentials and reprocessing a day. Over the years the DAGs drift apart, and every migration (Airflow 2 to 3, one cloud to another) means rewriting all of them.

Debussy sits on top of the orchestrator. A pipeline is a template filled with a few values, so a hundred ingestions look and behave the same way, and a fix in the template fixes all of them. The pipeline names no orchestrator: Debussy builds the Airflow DAG today, runs the same tasks locally with `debussy run`, and adding an orchestrator (Prefect, Dagster and Kestra are on the roadmap) changes no pipeline.

**Use them together:** keep your orchestrator; let Debussy generate the data pipelines it runs.

## Why not an ELT tool or service?

Managed ELT services (such as Fivetran or Stitch) and open-source ones (such as Airbyte or Meltano) offer many connectors and move data from a source to a warehouse. They solve the extract and load, and leave the rest to you: how history is kept, how tables are partitioned, how a day is reprocessed, how data flows through the layers and back out to operational systems. A hosted service also processes your data on its infrastructure and usually bills by volume, which grows with your data.

Debussy runs in your own infrastructure, on your orchestrator, under the Apache 2.0 license. It keeps every load in a raw vault, so any table can be rebuilt, loads partitioned raw tables, runs the transformations and sends results back (reverse ETL) with one model and one environment file. The data never leaves your platform.

**When they win:** you need a SaaS source with a complex API (a CRM, an ad platform) that Debussy has no template for, and you would rather pay than build. Both can live together: the Transient layer is reserved for data that lands from tools like these (Debussy ships no template that reads it yet).

## Why not CDC?

Change data capture (such as Debezium, AWS DMS or Google Datastream) reads the database's transaction log and streams every insert, update and delete, in near real time. It is the right tool when seconds matter or when you need every intermediate state of a row. It also asks for more: access to the database's log, often a streaming platform (Kafka) to operate, and a way to turn a stream of changes back into tables.

Most analytics runs on batches, from every 15 minutes to once a day. For those, Debussy extracts each window with a plain query (`WHERE updated >= window start AND updated < window end`), with read-only access and nothing to operate between runs, and reprocesses any window by rerunning it.

**When CDC wins:** latency under a few minutes, sources without a reliable "updated at" column, or hard deletes you must capture. CDC and Debussy can share a platform: Debussy for the batch sources, CDC for the few that need it.

## Why not an LLM writing the pipelines?

An LLM writes pipeline code fast. But each generated pipeline is a new piece of code to review, test and maintain, with conventions that change from one prompt to the next. Speed of writing was never the hard part: consistency, testing and keeping a hundred pipelines working for years are.

With Debussy, an LLM (or a person) writes a 30-line YAML file instead: smaller to review, checked by `debussy validate` and drawn by `debussy plan` before anything runs. The code that moves the data is the same tested code for every pipeline, so what the model gets wrong is limited to the values it filled in, which a reviewer can read in a minute.

**Use them together:** LLMs are good at writing Debussy YAML. Point one at the [examples](https://github.com/debussy-labs/debussy/tree/main/examples) and the [User's Guide](User's-Guide).

## Why not dbt or SQLMesh alone?

dbt and SQLMesh transform data that is already in the warehouse, and they do it well. They do not extract data from sources, keep the raw history, or send results back to other systems. Debussy runs dbt as one step of its transformation pipelines, next to ingestion and reverse ETL, with the same environment and the same layers.

## Why not our own framework?

Many companies have one, and Debussy started as one: it grew out of the Dotz data team's work, started in 2019, and became how every data team there built pipelines. An in-house framework encodes the team's best practices, but only that team maintains it, documents it and keeps it up to date with Airflow, the clouds and the databases. Debussy is the same idea, open source, so the work and the improvements are shared.

## When Debussy is not the right tool

- **Streaming and sub-minute latency.** Debussy is batch. Use CDC or a streaming engine.
- **A one-off script.** For a pipeline that runs once, a script is simpler.
- **A source Debussy has no template for**, such as a SaaS API, with no time to add one. An ELT connector gets you there faster. Or [contribute the template](Contributing-Guide).
