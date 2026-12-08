# Environment and data layers

The environment file tells Debussy where each layer of data lives, on which warehouse, and with which provider's credentials. Pipelines never hard-code a bucket or a dataset: they read them from the environment, so the same pipeline runs on BigQuery in production and on DuckDB on a laptop by switching the file.

1. [Where the file comes from](#where-the-file-comes-from)
2. [The TRACER layer model](#the-tracer-layer-model)
3. [The file](#the-file)
4. [Every key](#every-key)
5. [Example: Google Cloud](#example-google-cloud)
6. [Example: local, no cloud](#example-local-no-cloud)
7. [Checking and creating the buckets and schemas](#checking-and-creating-the-buckets-and-schemas)
8. [Upgrading from the flat layout](#upgrading-from-the-flat-layout)

## Where the file comes from

`debussy init` writes it for you. It asks for the provider (`gcp`, or `none` for local folders and DuckDB), the project, the warehouse and where each layer lives, with a default for each question: press Enter to accept it.

```bash
debussy init                                  # writes environment.yaml, asking each value
debussy init envs/prod.yaml --set project=my-project --no-input
debussy init --set provider=none --no-input   # local folders and a DuckDB warehouse
```

`--set KEY=VALUE` answers a question ahead (repeatable), `--no-input` asks nothing and takes the defaults, and `--force` overwrites an existing file. The file is validated before it is written.

Who reads it:

- **The `debussy` command**: `--env FILE`; without it, `$DEBUSSY_ENVIRONMENT_FILE`; without that, the nearest `environment.yaml` (or `.yml`) next to the pipeline or in a parent folder (`debussy env` starts from the current folder).
- **Airflow**: `load_dags(globals(), pipelines_dir="pipelines", environment_file="pipelines/environment.yaml")`.

Loading the environment exports every key as a variable `DEBUSSY__<KEY>` (`DEBUSSY__PROJECT`, `DEBUSSY__RAW_DATASET`, `DEBUSSY__RAW_VAULT_BUCKET`...), which compositions read as `${DEBUSSY__<KEY>}` and dbt profiles as `{{ env_var('DEBUSSY__RAW_DATASET') }}`. The bucket variables hold URIs (`gs://my-bucket/raw_vault`). So the [examples](https://github.com/debussy-labs/debussy/tree/main/examples) run on your project after `debussy init`, with no other change.

## The TRACER layer model

Debussy is opinionated about the layers a data platform has. It follows the **TRACER** model: four inbound layers (**T**ransient, **R**aw, **C**lean, **E**nhanced) and one outbound layer (**R**everse ETL). The environment names every layer, also the ones no shipped pipeline writes yet, so that new template pipelines and your own pipelines share the same places.

```mermaid
flowchart LR
  SRC[(Source)]
  subgraph T[Transient]
    L[landing_bucket<br/>data as it arrives]
  end
  subgraph R[Raw]
    RV[raw_vault_bucket<br/>Parquet, full history]
    RT[raw_dataset<br/>raw tables]
  end
  subgraph C[Clean]
    TR[trusted_dataset]
  end
  subgraph E[Enhanced]
    RF[refined_dataset]
  end
  subgraph RE[Reverse ETL]
    Q[reverse_etl_dataset<br/>query result]
    TMP[temp_dataset<br/>snapshot]
    F[reverse_etl_bucket<br/>files]
  end
  DST[(Database, SFTP,<br/>storage)]
  SRC --> RV --> RT --> TR --> RF --> Q --> TMP --> F --> DST
  SRC -.-> L -.-> RV
```

- **Transient**: data as it arrives, before any change. Reserved for template pipelines that land files first; the shipped ingestion reads the source directly.
- **Raw**: the data in a uniform format with its load metadata (`_load_flag`, `_ts_window_start`, `_ts_window_end`, `_ts_logical`, `_ts_ingestion`, `_hash_key`). Debussy writes it twice: the **raw vault** in storage, Parquet partitioned by the load window and kept so any table can be rebuilt, and the **raw tables** in the warehouse, where each run replaces its window's partition.
- **Clean**: quality checks, deduplication and validation. Built today by your dbt project (`WarehouseTransformationPhrase`), which takes its datasets from `profiles.yml`: point them at `trusted_dataset`. A raw-to-clean curation template is planned.
- **Enhanced**: business rules and enrichment, built the same way, in `refined_dataset`.
- **Reverse ETL**: a query writes a result table in `reverse_etl_dataset`, a snapshot of it goes to `temp_dataset`, and the snapshot is extracted to files in `reverse_etl_bucket`, then delivered to a database, an SFTP server or storage.

Outside Debussy: data catalog, lineage, observability and Data Vault modeling belong to the platform around it, not to the framework.

## The file

```yaml
providers:                       # by a name you choose; type = debussy.provider.<type>
  main:
    type: gcp
    connection_id: google_cloud_debussy
    project: my-gcp-project
    region: us-central1
    zone: us-central1-a

warehouse:
  type: bigquery                 # or duckdb
  provider: main                 # whose credentials it uses; optional with one provider

layers:
  transient:
    landing_bucket: gs://my-bucket/landing
  raw:
    raw_vault_bucket: gs://my-bucket/raw_vault
    raw_dataset: debussy_raw
  clean:
    trusted_dataset: debussy_trusted
  enhanced:
    refined_dataset: debussy_refined
  reverse_etl:
    reverse_etl_dataset: debussy_reverse_etl
    temp_dataset: debussy_temp
    reverse_etl_bucket: gs://my-bucket/reverse_etl

engines:                         # optional: only for pipelines that use the engine
  spark:
    provider: main               # Dataproc runs in this provider's project and region
    staging_bucket: gs://my-bucket/staging
    artifact_bucket: gs://my-bucket/artifacts
```

Four sections:

- **`providers`**: every provider the pipelines use, by a name you choose. `type` is the provider package (`gcp` is `debussy.provider.gcp`). Two providers of the same type are not supported yet.
- **`warehouse`**: where the `warehouse.*` actions (tables, loads, queries, extracts) run. Without one, a local run uses DuckDB (`.debussy/local/warehouse.duckdb`, and the storage folder `.debussy/local/storage` unless `--storage-root` is set) with a warning, and an Airflow DAG fails to build, since a DuckDB file on a worker's disk would lose the data.
- **`layers`**: the TRACER layers, with an explicit name for each place. Users can point each one anywhere, so every key keeps its own name, unique across the file.
- **`engines`**: settings an engine needs. Only `spark` (Dataproc) has some today; pandas needs none.

**Buckets are URIs**: the scheme says which storage it is (`gs://`). A local path (`/data`, `./data`, `~/data`) is a folder. A value with neither, such as `my-bucket/raw_vault`, gets the scheme of the provider that has storage. A prefix after the bucket is a folder inside it.

**Table names** are `<catalog>.<schema>.<table>`: the schema is a layer's dataset, and the catalog is the warehouse's `catalog`, else its provider's project. DuckDB ignores the catalog.

## Every key

| Key | Required | Used by | BigQuery | DuckDB (local) |
| --- | --- | --- | --- | --- |
| `providers.<name>.type` | with a provider | everything that uses the provider | `gcp` | no provider needed |
| `providers.<name>.connection_id` | with a provider | warehouse, storage, Dataproc, dbt | an Airflow connection; locally `DEBUSSY__GCP__<ID>` or Application Default Credentials | ignored |
| `providers.<name>.project`, `region`, `zone` | `project` with GCP | table names, bucket and dataset creation, Dataproc | GCP project, region and zone | ignored |
| `warehouse.type` | on Airflow | every `warehouse.*` action | `bigquery` | `duckdb` (the default for local runs) |
| `warehouse.provider` | with two or more providers | the warehouse's credentials | a provider name | omitted |
| `warehouse.catalog` | no | table names | default: the project | ignored |
| `layers.transient.landing_bucket` | no | Transient layer, reserved for templates | bucket URI | folder |
| `layers.raw.raw_vault_bucket` | yes | ingestion: the raw vault | bucket URI | folder |
| `layers.raw.raw_dataset` | yes | ingestion: the raw tables | dataset | schema |
| `layers.clean.trusted_dataset` | yes | Clean layer (dbt today, templates later) | dataset | schema |
| `layers.enhanced.refined_dataset` | no | Enhanced layer (dbt today, templates later) | dataset | schema |
| `layers.reverse_etl.reverse_etl_dataset` | yes | reverse ETL: the query result | dataset | schema |
| `layers.reverse_etl.temp_dataset` | yes | reverse ETL: the snapshot | dataset | schema |
| `layers.reverse_etl.reverse_etl_bucket` | yes | reverse ETL: the files | bucket URI | folder |
| `engines.spark.staging_bucket`, `artifact_bucket` | only with Spark | Dataproc staging, and the PySpark script | bucket URI | not used |
| `engines.spark.provider` | with two or more providers | the project and region Dataproc runs in | a provider name | not used |

A pipeline that uses Spark when the environment has no `engines.spark` fails with a message naming the missing section. An unknown key fails too, naming it.

## Example: Google Cloud

```bash
debussy init --set project=my-project --no-input
export DEBUSSY__GCP__GOOGLE_CLOUD_DEBUSSY='{"project": "my-project", "key_path": "~/keys/debussy.json"}'
debussy env check
debussy env create
```

This writes the layout above, with every bucket under `gs://my-project-debussy/<layer>` and the datasets `debussy_raw`, `debussy_trusted`, `debussy_refined`, `debussy_reverse_etl` and `debussy_temp`, so Debussy's datasets sort together in a shared project. On Airflow, the provider's `connection_id` names an Airflow connection, for example `AIRFLOW_CONN_GOOGLE_CLOUD_DEBUSSY` with a `key_path` in its extra.

## Example: local, no cloud

No file is needed: a local run without a warehouse uses DuckDB and `.debussy/local/storage`, with one warning. To pick the places, `debussy init --set provider=none --no-input` writes:

```yaml
warehouse:
  type: duckdb
layers:
  transient:
    landing_bucket: .debussy/local/storage/landing
  raw:
    raw_vault_bucket: .debussy/local/storage/raw_vault
    raw_dataset: debussy_raw
  clean:
    trusted_dataset: debussy_trusted
  enhanced:
    refined_dataset: debussy_refined
  reverse_etl:
    reverse_etl_dataset: debussy_reverse_etl
    temp_dataset: debussy_temp
    reverse_etl_bucket: .debussy/local/storage/reverse_etl
```

`--set base=DIR` puts the folders under another base. On the command line, `--warehouse FILE` and `--storage-root DIR` win over the environment: `--warehouse` picks DuckDB and its file, and `--storage-root` maps `gs://<bucket>/<path>` to `DIR/<bucket>/<path>`, so a GCP environment also runs with no cloud. Every `*_dataset` is a DuckDB schema. The [local runs guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md) has the details.

## Checking and creating the buckets and schemas

```bash
debussy env check          # which buckets and schemas exist
debussy env create         # create the missing ones, after asking
debussy env create --yes   # without asking
```

`env check` lists each bucket once, with the keys that use it, and each warehouse schema of the layers, with its state: `ok`, `missing`, or `unknown` with the reason (no credentials, no permission). `env create` lists what is missing, asks, and creates it in the provider's project and region. It never changes or deletes what exists. A local path is a folder, created with its parents; on DuckDB a schema is created in the warehouse file. Both exit with 1 while something is missing or unknown, so they fit in CI.

No Terraform or Pulumi is involved: each provider says how to check and create its buckets (`BUCKETS`), and each warehouse its schemas (`schema_exists`, `create_schema`).

## Upgrading from the flat layout

Debussy 1.x and the 2.0 pre-releases up to rc1 used a flat file (`project`, `region`, `raw_vault_bucket`, `raw_dataset`... at the top level). Loading one fails with a message that prints the same values in the new layout: paste it over the file. Along the way:

- `data_lakehouse_connection_id` became the provider's `connection_id`.
- `raw_vault_dataset` was removed: nothing used it.
- `region`, `zone`, `staging_bucket` and `artifact_bucket` moved: the first two to the provider, the buckets to `engines.spark`.
