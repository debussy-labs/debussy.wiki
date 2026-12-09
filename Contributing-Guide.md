# How to Contribute

We'd love to accept your patches and contributions to this project. There are just a few small guidelines you need to follow.

1. [Code reviews](#code-reviews)
2. [Development environment](#development-environment)
3. [Tests and lint](#tests-and-lint)
4. [Where to add things](#where-to-add-things)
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

- Python 3.11 or later (CI tests 3.11 and 3.13).
- [uv](https://docs.astral.sh/uv/) to create environments and install packages. `pip` works too, only slower.
- Git.
- Optional: the [Google Cloud CLI](https://cloud.google.com/sdk/docs/install), to run GCP pipelines against a real project (`gcloud auth application-default login`).

Clone the repository and create an environment. Pick the setup that matches what you work on:

```bash
git clone https://github.com/debussy-labs/debussy.git
cd debussy
uv venv --python 3.13 .venv
source .venv/bin/activate

# The core, the local orchestrator and the CLI, with Google Cloud and DuckDB (no Airflow):
uv pip install -e ".[gcp,nocloud]" pytest

# Everything CI tests, Airflow included (pinned versions):
uv pip install -r ci/requirements-ci-3.13.txt
uv pip install --no-deps -e .
```

The pinned requirements come from `ci/requirements-ci.in`; `ci/compile.sh` regenerates them. `mysqlclient` needs the MySQL client headers to build; on Debian or Ubuntu, `sudo apt install default-libmysqlclient-dev pkg-config`.

## Tests and lint

```bash
pytest                                  # the whole suite
pytest tests/engine_pandas -q           # one folder
uvx ruff check . && uvx ruff format --check .
```

- **Characterization tests** (`tests/characterization`) build every example DAG and compare it with a committed snapshot. A change to a generated DAG must be intended: regenerate the snapshots with `DEBUSSY_UPDATE_SNAPSHOTS=1 pytest tests/characterization`, review the diff and explain it in the pull request.
- **The core imports no orchestrator or cloud SDK.** A test blocks `airflow` and `google` while importing `debussy.core`, and the CI job "Core without Airflow" runs the suite without Airflow. Tests that need Airflow are skipped there.
- **The no-cloud slice.** The CI job "No cloud" installs only the `nocloud` extra and runs the SQLite example end to end.
- **Lint and format** use [ruff](https://docs.astral.sh/ruff/), configured in `pyproject.toml`. Install [pre-commit](https://pre-commit.com/) (`uv tool install pre-commit`) and run `pre-commit install` to run them on every commit; the ruff version in `.pre-commit-config.yaml` matches CI.

## Where to add things

Debussy keeps three things apart: the **orchestrator** that schedules and runs the tasks, the **engine** that processes the data inside a task, and the **provider** where the data and the credentials are. The [Architecture section of Home](Home#architecture) has the detailed tree and [where to add](Home#where-to-add-things) a pipeline, an action, a cloud, an engine or a warehouse. In short:

- **A pipeline type or a motif** goes in `pipeline/`. Motifs describe their work as `TaskSpec` objects (`debussy.core.contracts.tasks`): a Python callable, or a named action such as `warehouse.load`, whose name and params are in its contract module (`debussy.core.contracts.actions`). A new pipeline type is registered in `COMPOSITION_TYPES` (`debussy/pipeline/__init__.py`).
- **A cloud** goes in `provider/<cloud>/` with its extra, declares what it offers in its `__init__` (`WAREHOUSES`, `BUCKETS`, `LOCAL_ACTIONS`, `AIRFLOW`), and is listed in `debussy.provider.PROVIDER_PACKAGES`. Orchestrators and pipelines never import a provider package; a test checks it.
- **An engine** goes in `engine/<engine>/`. One that runs outside the task, on a runner, declares its `engines.<name>` section and its `debussy init` questions (`ENVIRONMENT`, `INIT`) and is listed in `debussy.engine.ENGINE_PACKAGES`.
- **A warehouse** implements the five `warehouse.*` actions of `debussy.core.contracts.actions.warehouse`; `debussy.provider.warehouses` explains the steps.
- Imports of optional dependencies happen inside the functions that need them, so the base install still imports.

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

**The core names nothing it does not own** (test). No provider, cloud, warehouse, engine or pipeline type appears in the core's code: providers and engines declare what they add (`WAREHOUSES`, `STORAGE_SCHEMES`, `INIT`, `SPARK_RUNNERS`, `ENVIRONMENT`...), and the core reads the declarations. Orchestrators and pipelines import no provider package (test).

**Protocols live with who defines them.** A phrase or motif protocol goes in the package of the consumer that accepts several implementations of it (`debussy.pipeline.<type>.protocols`). When it gets consumers in more than one pipeline type, it moves up to `debussy.core.model` as a generic role.

**Engines.** An engine that runs outside the task (Spark) has an `engines.<name>` section in the environment, declared by its package. An engine that runs in the task's process (pandas) has none: process-wide settings would leak into every other task, and tuning such as a chunk size belongs to the pipeline.

**Named actions.** A motif emits a named action with plain params; each orchestrator implements it with what it has (a provider operator on Airflow where one exists, a Python function locally). A motif that emits neutral actions has a neutral name.

## Running pipelines locally

The editable install puts the `debussy` command on your path, so you can try a change without Airflow. The [User's Guide](User's-Guide#the-debussy-command) documents every command and option; for development, these are the most useful:

```bash
# A quick end-to-end loop, with no cloud (needs the nocloud extra): SQLite, Parquet files, DuckDB.
mkdir -p .debussy
python -c "import sqlite3; sqlite3.connect('.debussy/sakila.db').executescript(open('examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql').read())"
export SQLITE_SAKILA_CONNECTION='{"path": ".debussy/sakila.db"}'
debussy run examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml --root . \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 \
  --storage-root .debussy/lake --warehouse .debussy/warehouse.duckdb

# Check what a change does to a pipeline, without running it (this Dataproc example needs the gcp extra):
debussy validate examples/data_ingestion/mysql_sakila_ingestion/composition_daily.yaml --root .
debussy plan examples/data_ingestion/mysql_sakila_ingestion/composition_daily.yaml --root .
```

- `validate` tells you whether a new motif or action can run on the local orchestrator. A named action without a local implementation shows up here; declare it in its provider's `LOCAL_ACTIONS`, or register a cloud-neutral one in `orchestrator/local/actions.py` (see [Where to add things](Home#where-to-add-things)).
- `plan` prints the task ids, the actions and the dependencies, the same as in the Airflow DAG. Compare it before and after a change; the characterization snapshots check the Airflow side.
- `run` writes a JSON summary under `.debussy/runs/`, with each task's params, result and error, which helps when a task fails. `--only TASK` reruns one task.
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
- Add an entry to `CHANGELOG.md` under "Unreleased" ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format). A breaking change goes in "Breaking changes", with its migration step, and in `docs/migration.md` when users must act.
- CI must pass: lint, the test suite on Python 3.11 and 3.13 with Airflow 3.4, "Core without Airflow" and "No cloud". The required status check is "Lint and test".

## Releases

Maintainers publish pre-releases at the end of a phase or a block of changes worth testing from outside, not for every pull request. To cut a release:

1. A pull request sets `__version__` in `debussy/__init__.py` and adds the CHANGELOG entry.
2. After it is merged, push a tag `v<version>` on that commit, for example `v2.0.0rc1`.
3. The `release.yml` workflow builds the package, checks that the tag matches the version, publishes to PyPI with Trusted Publishing, and creates a GitHub Release. Tags that are not a plain `vX.Y.Z` are marked as pre-releases.
