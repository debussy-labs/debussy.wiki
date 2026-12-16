# How to Contribute

We'd love to accept your patches and contributions to this project. There are just a few small guidelines you need to follow.

Looking for a place to start? Issues labeled [good first issue](https://github.com/debussy-labs/debussy/labels/good%20first%20issue) are small and well scoped, and [help wanted](https://github.com/debussy-labs/debussy/labels/help%20wanted) marks the ones where we would welcome a hand, such as a new database, warehouse or orchestrator. Documentation fixes and new examples are always welcome.

1. [Code reviews](#code-reviews)
2. [Development environment](#development-environment)
3. [Tests and lint](#tests-and-lint)
4. [Code structure](#code-structure) and [code layout rules](#code-layout-rules)
5. [Running pipelines locally](#running-pipelines-locally)
6. [Running the examples on Airflow](#running-the-examples-on-airflow)
7. [Pull requests](#pull-requests)
8. [Releases](#releases)

## Code reviews

All submissions, including those by project members, require review. We use GitHub pull requests for this purpose; see [GitHub Help](https://docs.github.com/en/pull-requests) for more on pull requests.

Before opening a pull request for a feature change, please open a [GitHub issue](https://github.com/debussy-labs/debussy/issues) to discuss the use case and the proposal with the maintainers. After that, fork the project, improve it and open a pull request. You can also find us on [Discord](https://discord.gg/FpNX79pY).

## Development environment

Debussy is developed on Linux and macOS. On Windows, use [WSL 2](https://learn.microsoft.com/en-us/windows/wsl/install) with Ubuntu and [VS Code Remote - WSL](https://code.visualstudio.com/docs/remote/wsl-tutorial), or another IDE that supports Python.

You need:

- Python 3.11.5 or later (CI tests 3.11, 3.12, 3.13 and 3.14).
- [uv](https://docs.astral.sh/uv/) to create environments and install packages. `pip` works too, only slower.
- Git.
- Optional: the [Google Cloud CLI](https://cloud.google.com/sdk/docs/install), to run GCP pipelines against a real project (`gcloud auth application-default login`).

Clone the repository and create an environment. Pick the setup that matches what you work on:

```bash
git clone https://github.com/debussy-labs/debussy.git
cd debussy
uv venv --python 3.14 .venv
source .venv/bin/activate

# The core, the local orchestrator and the CLI, with DuckDB, and the dev tools (pytest, ruff, ty):
uv pip install -e ".[nocloud]" --group dev

# Everything, from the lock file (what the "Test from uv.lock" job installs):
uv sync --locked --all-extras --no-extra airflow-mysql

# Everything CI tests, Airflow included (pinned versions that follow Airflow's constraints):
uv pip install -r ci/requirements-ci-3.14.txt
uv pip install --no-deps -e . --group dev
```

One environment is enough to run the test suite. To try a branch by hand, keep one environment per orchestrator: one for the `debussy` command (for example `.venvs/debussy` with `.[gcp,nocloud]`) and one for Airflow (`.venvs/debussy-airflow` with `.[airflow-gcp,nocloud]`). Airflow brings many dependencies and pins some of them, so keeping it apart means local runs see the packages a user without Airflow gets. [docs/testing.md](https://github.com/debussy-labs/debussy/blob/main/docs/testing.md) has the commands.

`make install` runs the first install. `uv.lock` locks every dependency: after a change to `pyproject.toml`, run `uv lock` and commit it (CI checks it with `uv lock --check`, and `audit.yml` audits it for vulnerabilities). The pinned requirements come from `ci/requirements-ci.in`; `ci/compile.sh` regenerates them. `mysqlclient` needs the MySQL client headers to build; on Debian or Ubuntu, `sudo apt install default-libmysqlclient-dev pkg-config`.

## Tests and lint

```bash
pytest
pytest tests/engine_pandas -q
ruff check . && ruff format --check .
ty check debussy
```

[docs/testing.md](https://github.com/debussy-labs/debussy/blob/main/docs/testing.md) says what each CI job runs and how to test a branch by hand, locally and on Airflow, including the end-to-end script `tests/e2e/matrix.py`.

- **Characterization tests** (`tests/characterization`) build every example DAG and compare it with a committed snapshot. A change to a generated DAG must be intended: regenerate the snapshots with `DEBUSSY_UPDATE_SNAPSHOTS=1 pytest tests/characterization` (and `tests/migrate`, the `debussy migrate` golden files), review the diff and explain it in the pull request.
- **The core imports no orchestrator or cloud SDK.** A test blocks `airflow` and `google` while importing `debussy.core`, and the CI job "Core without Airflow" runs the suite without Airflow. Tests that need Airflow are skipped there.
- **The no-cloud slice.** The CI job "Minimal install" installs only the `nocloud` extra and runs the SQLite examples; "No cloud, end to end" runs the SQLite and DuckDB cases of `tests/e2e/matrix.py`, locally and on Airflow, with pandas and Spark, in three shards.
- **No test reaches a cloud or a database server.** Cloud clients are faked (S3, ADLS), and databases are SQLite and DuckDB.
- **Lint and format** use [ruff](https://docs.astral.sh/ruff/), configured in `pyproject.toml`, with the bandit (`S`), pytest (`PT`), simplify, comprehension and performance rules, and docstrings in the Google convention (`D`; a missing docstring is allowed outside `debussy/core/model`). Silence a false positive with `# noqa: <code>` and the reason. **Types** are checked with [ty](https://docs.astral.sh/ty/) (`make ty`), not blocking yet. Install [pre-commit](https://pre-commit.com/) (`uv tool install pre-commit`) and run `pre-commit install` to run them on every commit; the ruff version in `.pre-commit-config.yaml` matches CI and the `dev` group.

## Code structure

Debussy keeps three things apart: the **orchestrator** that schedules and runs the tasks, the **engine** that processes the data inside a task, and the **provider** where the data and the credentials are. The [architecture diagram](Home#architecture) shows how they fit together; [docs/architecture.md](https://github.com/debussy-labs/debussy/blob/main/docs/architecture.md) has the detailed diagrams (packages, semantic model, environment, local and Airflow runs, provider registry), and the [Architecture Decision Records](https://github.com/debussy-labs/debussy/tree/main/docs/adr) say why each piece is the way it is.

### What lives where

```
debussy/
├── __init__.py
├── __main__.py         # python -m debussy
├── cli/                # the debussy command: init, env, plan, validate, run, migrate
│   │                   # (pipelines.py, environment.py, graph.py: plan --format, errors.py)
│   └── migrate/        #   debussy migrate: 1.x pipelines, DAG files and environment
├── core/               # imports no orchestrator, engine or cloud SDK
│   ├── model/          #   the semantic model: composition, movement, phrase, motif
│   ├── contracts/      #   what orchestrators and providers implement:
│   │   ├── tasks/      #     TaskSpec, RunContext, ActionRegistry, each task's doc_md
│   │   ├── actions/    #     the named actions and their params: warehouse, spark,
│   │   │               #     storage, rdbms, credentials, dbt
│   │   ├── table.py    #     the neutral table definition the warehouse actions take
│   │   └── workflow.py #     the workflow service an orchestrator implements, build_workflow
│   ├── config/         #   the pipeline (pipeline.py, the YAML shape in shape.py), the
│   │   │               #   composition config, finding and loading pipeline YAML
│   │   └── environment/ #  platform, providers, warehouse, TRACER layers and engines;
│   │                   #   earlier layouts (migration.py); debussy init (scaffold.py)
│   ├── deprecation.py  #   the warning of old keys and names, until 3.0
│   ├── lifecycle.py    #   the start and end of every pipeline (debussy.begin, debussy.noop)
│   └── local.py        #   the local home (.debussy/local)
├── engine/             # processing engines
│   ├── pandas/         #   runs inside the task (base install): RDBMS extraction to
│   │                   #   Parquet, and files loaded into databases by the reverse ETL
│   └── spark/          #   the Spark jobs a runner runs (Dataproc, local spark-submit),
│                       #   JDBC URLs and drivers; declares engines.spark and its questions
├── orchestrator/       # where the pipelines run
│   ├── airflow/        #   no cloud-specific code (extra: airflow); load_dags
│   │   ├── dag/        #     how a pipeline becomes a DAG: service, loader, run_dates, arguments
│   │   ├── tasks/      #     how a TaskSpec becomes an operator: build, actions (the
│   │   │               #     action table), fallback (DebussyActionOperator)
│   │   └── operators/  #     Debussy's own operators: lifecycle, rdbms, staging, storage,
│   │                   #     credentials, connections, storages, dbt
│   └── local/          #   in-process runs, used by the debussy command (base install)
├── pipeline/           # the pipelines Debussy ships, one package per pipeline type
│   ├── data_ingestion/ #   BigQuery and RDBMS sources to the warehouse: composition/,
│   │                   #   config/, movement.py, phrase/, motif/, protocols.py
│   ├── data_transformation/  # dbt: composition.py, config.py, movement.py, phrase.py...
│   └── reverse_etl/    #   from the warehouse back to databases and files
└── provider/           # where the data and the credentials are, grouped by kind
    ├── __init__.py     #   PROVIDER_PACKAGES, and what each package may declare
    ├── routing/        #   neutral routers that read the declarations: warehouse, spark,
    │                   #   storage, resources (debussy env check / create)
    ├── connections/    #   a connection's settings, secrets (secrets.py), credentials
    │                   #   staged for remote jobs (staged.py), database drivers
    │                   #   (drivers.py), downloaded JARs (jars.py)
    ├── cloud/          #   where pipelines run and keep their files:
    │   ├── gcp/        #     Cloud Storage, BigQuery (bigquery/), Dataproc (dataproc/),
    │   │               #     Secret Manager (extra: gcp); airflow.py (extra: airflow-gcp)
    │   ├── aws/        #     S3 with boto3, the local Spark runner's S3A (extra: aws)
    │   ├── azure/      #     ADLS Gen2, the local Spark runner's ABFS (extra: azure)
    │   └── nocloud/    #     local folders, a DuckDB warehouse (duckdb/), the local
    │                   #     Spark runner (extra: nocloud)
    ├── platform/       #   data platforms on any cloud:
    │   └── actian/     #     Ingres sources and the Actian warehouse (data_platform/),
    │                   #     over ODBC or JDBC (extras: actian, actian-jdbc)
    └── transfer/       #   ways to move files that are no cloud's storage:
        └── sftp/       #     SFTP with paramiko; airflow.py uses the SFTP provider
```

### Where to add things

- A pipeline type or a motif goes in `pipeline/`, one package per pipeline type (see [Code layout rules](#code-layout-rules)). Motifs describe their work as `TaskSpec` objects (`debussy.core.contracts.tasks`): a Python callable, or a named action such as `warehouse.load`. Each family of actions has a contract module in `debussy.core.contracts.actions` (`warehouse`, `spark`, `storage`, `rdbms`, `credentials`, `dbt`) with the action names and their params; a new pipeline type is registered in `COMPOSITION_TYPES` (`debussy/pipeline/__init__.py`). Motifs that emit neutral actions have neutral names (`LoadStorageToTableMotif`, `CreateTableMotif`, `WarehouseQueryMotif`...).
- A new family of actions gets its contract module in `core/contracts/actions/`. A named action is implemented once per orchestrator: locally as a callable, usually from a provider (`LOCAL_ACTIONS` in the provider package, collected by `orchestrator/local/actions.py`), and on Airflow as an operator. A cloud action's operator is declared in the Airflow side of its provider (`airflow.py`: `OPERATOR_ACTIONS` and `FACTORIES`), which `orchestrator/airflow/tasks/actions.py` collects; cloud-neutral actions are declared there directly, with their operators in `orchestrator/airflow/operators/`.
- A provider goes in `provider/<kind>/<name>/` (`cloud/`, `platform/`, `transfer/`; a new kind, such as `api/` for web API sources, adds its package) with its extra, and in `PROVIDER_PACKAGES`. Its `__init__` declares what it offers, and the routers, the core and the orchestrators read those declarations, so they name no provider: `FILE_SYSTEMS` and `BUCKETS` (its storage, for runs and for `debussy env`), `STORAGE_SCHEMES` and `BUCKET_URIS` (its URIs), `SCAFFOLD` (its `debussy init` questions), `WAREHOUSES`, `WAREHOUSE_LOAD_SCHEMES` and `WAREHOUSE_CONNECTIONS` (a warehouse and what it reads), `SPARK_RUNNERS` and `SPARK_STORAGE` (Spark), `SECRET_STORES`, `STORAGE_DESTINATIONS`, `LOCAL_ACTIONS`, `EXTRAS` and `AIRFLOW`. The docstring of `debussy.provider` lists them all. `airflow.py` is the only module of a provider that imports Airflow (one known exception, the Actian warehouse's connection lookup, is tracked in [#135](https://github.com/debussy-labs/debussy/issues/135)).
- An engine goes in `engine/<engine>/`. An engine that runs outside the task, on a runner, is listed in `ENGINE_PACKAGES` (`debussy/engine/__init__.py`) and declares its `engines.<name>` section (`ENVIRONMENT`) and its `debussy init` questions (`SCAFFOLD`); the providers declare its runners (Spark: `SPARK_RUNNERS`, with the platform each runs on). The core names no engine.
- A warehouse implements the five `warehouse.*` actions of `debussy.core.contracts.actions.warehouse` in `<provider>/<product>/warehouse.py` (BigQuery in `cloud/gcp/bigquery/warehouse.py`, Actian in `platform/actian/data_platform/warehouse.py`), declared in the provider's `WAREHOUSES` (and, for Airflow operators, `AIRFLOW_WAREHOUSES` in its `airflow.py`). It may also define `schema_exists` and `create_schema` for `debussy env`. A cloud's warehouse goes in that cloud's provider (Redshift in `cloud/aws/redshift/`), a cloud-agnostic one in a platform of its own (`platform/snowflake/`). `debussy.provider.routing.warehouse` explains the steps. Without Airflow operators, its actions run in the task with `DebussyActionOperator`.
- On Airflow, a cloud action whose provider is not installed (or with `DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS=false`) runs its local function inside the task (`DebussyActionOperator`), with the Airflow connection's credentials and a warning; it needs the cloud's client libraries and loses deferrable mode, job links, job cancellation and OpenLineage.

## Code layout rules

These keep the package easy to navigate as it grows. Tests enforce the ones marked (test): `tests/test_code_layout.py` for size, depth and names, `tests/test_provider_registry.py` for what the core names.

**Size and depth.** A folder holds 5 to 15 items, the package is 2 to 4 levels deep, and a module has 200 to 500 lines, 600 at most (test: more than 15 items, more than 4 levels or more than 600 lines fails). The domain beats the size: a small module that is one concept stays on its own, and a split follows the concepts, not the line count.

**Where code goes.**

- `core/model/` is the semantic model, one module per concept (composition, movement, phrase, motif), and nothing specific to a pipeline type.
- `core/contracts/` is what orchestrators and providers implement: the task contract, one module per family of named actions (`actions/warehouse.py`, `actions/spark.py`...), the table definition and the workflow service.
- `core/config/` reads the environment and the pipeline YAML; `core/lifecycle.py` has the start and end every pipeline shares.
- `pipeline/` has one package per pipeline type at its root; a pipeline type uses a folder for a layer (`motif/`, `phrase/`) only when it has more than one module.
- `orchestrator/local/` stays minimal: no scheduler.

**Names do not repeat their package** (test). No module or package repeats a name already in its import path: `debussy.core.config.environment` holds `ConfigEnvironment` in its `__init__.py` instead of an `environment/environment.py`, and the reverse ETL's movement is `pipeline/reverse_etl/movement.py`, not `pipeline/reverse_etl/movement/reverse_etl.py`. Name a module for what it holds inside its package.

**The core names nothing it does not own** (test). No provider, cloud, warehouse, engine or pipeline type appears in the core's code: providers and engines declare what they add (`WAREHOUSES`, `STORAGE_SCHEMES`, `SCAFFOLD`, `SPARK_RUNNERS`, `ENVIRONMENT`...), and the core reads the declarations. Orchestrators and pipelines import no provider package (test).

**Protocols live with who defines them.** A phrase or motif protocol goes in the package of the consumer that accepts several implementations of it (`debussy.pipeline.<type>.protocols`). When it gets consumers in more than one pipeline type, it moves up to `debussy.core.model` as a generic role.

**Engines.** An engine that runs outside the task (Spark) has an `engines.<name>` section in the environment, declared by its package. An engine that runs in the task's process (pandas) has none: process-wide settings would leak into every other task, and tuning such as a chunk size belongs to the pipeline.

**Named actions.** A motif emits a named action with plain params; each orchestrator implements it with what it has (a provider operator on Airflow where one exists, a Python function locally). A motif that emits neutral actions has a neutral name.

## Architecture decisions

Decisions that shape the architecture, the public interface or the way the project works are recorded as [Architecture Decision Records](https://github.com/debussy-labs/debussy/tree/main/docs/adr) in `docs/adr/`, one file per decision. A pull request that takes such a decision adds a record (Proposed or Accepted), or a new record that supersedes an older one; an accepted record is never rewritten, only its status changes. The [index](https://github.com/debussy-labs/debussy/tree/main/docs/adr#readme) has the template and the lifecycle. Bug fixes and small choices stay in the CHANGELOG and the pull request.

When a change alters what a diagram of [docs/architecture.md](https://github.com/debussy-labs/debussy/blob/main/docs/architecture.md) shows, update the diagram in the same pull request.

## Running pipelines locally

The editable install puts the `debussy` command on your path, so you can try a change without Airflow. The [User's Guide](User's-Guide#the-debussy-command) documents every command and option; for development, these are the most useful:

```bash
# A quick end-to-end loop, with no cloud (needs the nocloud extra): SQLite, Parquet files, DuckDB.
mkdir -p .debussy
python -c "import sqlite3; sqlite3.connect('.debussy/sakila.db').executescript(open('examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql').read())"
export SQLITE_SAKILA_CONNECTION='{"path": ".debussy/sakila.db"}'
debussy run examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml --local --logical-date 2006-02-15 --data-interval-end 2006-02-16

# Check what a change does to a pipeline, without running it (this Dataproc example needs the gcp extra):
debussy validate examples/data_ingestion/mysql_sakila_ingestion/composition_daily.yaml
debussy plan examples/data_ingestion/mysql_sakila_ingestion/composition_daily.yaml
```

- `validate` tells you whether a new motif or action can run on the local orchestrator. A named action without a local implementation shows up here; declare it in its provider's `LOCAL_ACTIONS`, or register a cloud-neutral one in `orchestrator/local/actions.py` (see [Where to add things](#where-to-add-things)).
- `plan` prints the task ids, the actions and the dependencies, the same as in the Airflow DAG. Compare it before and after a change; the characterization snapshots check the Airflow side.
- `run` writes a JSON summary under `.debussy/local/runs/`, with each task's params, result and error, which helps when a task fails. `--only TASK` reruns one task.
- `.debussy/` is local scratch space; keep it out of commits.

## Running the examples on Airflow

The quickest way to see the example DAGs in Airflow 3 is `airflow standalone` in your development environment (the CI setup above includes Airflow):

```bash
export AIRFLOW_HOME=$PWD/.airflow
mkdir -p "$AIRFLOW_HOME/dags"
ln -s "$PWD/examples" "$AIRFLOW_HOME/dags/examples"
export DEBUSSY__DAGS_FOLDER="$AIRFLOW_HOME/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
# Placeholder connections, so every example DAG parses:
export AIRFLOW_CONN_GOOGLE_CLOUD_DEBUSSY='google-cloud-platform://'
export AIRFLOW_CONN_MYSQL_DEV='mysql://user:password@localhost:3306/db'

airflow dags reserialize
airflow dags test <dag_id> <date>                     # one run, in the terminal; the date must be inside the DAG's start/end window
airflow standalone                                      # the web UI at http://localhost:8080
```

`examples/dags.py` is the loader: it builds one DAG per example YAML. Tasks that call Google Cloud need real credentials. [Astro CLI](https://github.com/astronomer/astro-cli) or the official [Docker Compose](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html) work too: install `debussy` with its extras in the image and mount `examples/` under the DAGs folder.

## Pull requests

- Keep each pull request to one focused change, with tests.
- Code, comments, commit messages and documentation are in English.
- A design decision adds or supersedes an [Architecture Decision Record](#architecture-decisions).
- Add an entry to `CHANGELOG.md` under "Unreleased" ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format). A breaking change goes in "Breaking changes", with its migration step, and in `docs/migration.md` when users must act.
- CI must pass: lint, the test suite on Python 3.11 to 3.14 with Airflow 3.4, the test from `uv.lock`, "Core without Airflow", "Minimal install" and the no-cloud end-to-end shards; CodeQL scans each pull request too. The required status check is "Lint and test". Some guards are repository settings rather than files: CodeQL default setup, secret scanning with push protection, private vulnerability reporting and Dependabot security updates. The [testing guide](https://github.com/debussy-labs/debussy/blob/main/docs/testing.md) describes each job.

## Releases

Maintainers publish pre-releases at the end of a phase or a block of changes worth testing from outside, not for every pull request. To cut a release:

1. A pull request sets `__version__` in `debussy/__init__.py` and adds the CHANGELOG entry. The Spark job's URI holds the version, so it also regenerates the characterization snapshots.
2. After it is merged, push a tag `v<version>` on that commit, for example `v2.0.0rc1`.
3. The `release.yml` workflow builds the package with `uv build`, checks that the tag matches the version, publishes to PyPI with Trusted Publishing, and creates a GitHub Release. Tags that are not a plain `vX.Y.Z` are marked as pre-releases.
