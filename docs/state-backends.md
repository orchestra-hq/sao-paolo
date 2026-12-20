# Adding a state backend

How to add a new place for `orc` to keep dbt state. S3 (`s3.py`), GCS (#50) and Azure (#52)
were each added this way. This page records the decisions they share and the review findings
they hit, so the next backend doesn't have to rediscover them.

## How state flows

- `state_file` (or `ORCHESTRA_STATE_FILE`) is a string. `backend_config_from_state_location`
  in `state_types.py` picks the backend from its prefix (`s3://`, `gs://`, `abfss://`, ...).
  Anything without a known prefix is a local path.
- `ORCHESTRA_API_KEY` always wins: with it set, the HTTP backend is used and `state_file` is
  ignored. So managed Orchestra runs never reach these backends. They're for people running
  `orc` themselves.
- `factory.py` builds the backend. Import the SDK inside the `match` arm, so it's only needed
  when that backend is configured.
- A backend implements `load() -> StateApiModel` and `save(StateApiModel)` (`base.py`).
- `load_state` runs **before** dbt, after source freshness. `save_state` runs **after** dbt
  exits (dbt runs as a subprocess). There's no dbt adapter connection we can reuse at either
  point, so each backend opens its own connection.
- `save_state` re-reads the backend, applies this run's updates and saves the whole map back.
  That keeps a concurrent run's writes and other accounts' entries in a shared file (#111).
  The HTTP backend is the exception: it's sent only this run's updates, because the API upserts.

## Rules every backend follows

1. **The URI says where. The SDK's own credential chain says who.** No credentials in the
   URI or in `pyproject.toml`. Use the platform's default chain: the AWS chain, ADC,
   `DefaultAzureCredential`. If an env var could point somewhere other than the URI (like
   `AZURE_STORAGE_CONNECTION_STRING` naming a different account), reject the mismatch. Never
   silently read or write somewhere the URI didn't name.
2. **A missing object is a first run. A missing container is a config error.**
   - The object or table doesn't exist yet: `load` logs and returns `StateApiModel(state={})`,
     and `save` creates it.
   - The bucket, container, dataset, schema or stage doesn't exist: raise `StateLoadError`.
   - If the SDK returns the same 404 for both, check the parent before deciding. GCS does this.
3. **Every failure becomes `StateLoadError` / `StateSaveError`.** That includes client setup:
   a bad connection string, missing config files, an import error inside the backend. The CLI
   warns on load failures, and fails a run on save failures only when the load succeeded.
   A raw SDK exception crashes the run instead. Review flagged this on both GCS and Azure.
4. **Credential errors and permission errors get different messages.** Credential errors say
   how to log in (`gcloud auth application-default login`, `az login`, ...). Permission errors
   name the role or grant needed. Check exception subclass order: in Azure,
   `ClientAuthenticationError` is a subclass of `HttpResponseError`.
5. **Writes are atomic per save.** Blob stores overwrite in one put. Table backends use one
   `MERGE` per save (see below).
6. **Serialise with `state.model_dump_json(exclude_none=True)`. Validate with
   `StateApiModel.model_validate`.** Wrap JSON and validation errors in `StateLoadError`, and
   include the URI in the message.
7. **Log through `logging.py`.** Add a label to `StateBackendLabel` and `_LOAD_MESSAGE_LABEL`,
   and to the tuple in `log_state_saved` so the save message names the backend.

## Two kinds of backend

### Object backends (S3, GCS, Azure, Snowflake stage, Databricks volume)

These store one JSON object at a path, the same shape as the local file. Copy `gcs.py` or
`azure.py`; the structure carries over directly.

### Table backends (Snowflake, Databricks, BigQuery, DuckDB, MotherDuck)

These store state as a warehouse table that users can query. Every table backend uses the
same table shape, so state can move between them and the docs only describe it once:

| column | type | notes |
| --- | --- | --- |
| `asset_external_id` | string, unique | the `StateApiModel.state` key |
| `item` | the platform's JSON type (`VARIANT`, `JSON`, `STRING` on Databricks) | `StateItem` as JSON. A JSON blob, so new `StateItem` fields don't need a migration |
| `updated_at` | timestamp | server time of the write |

- `load`: `SELECT asset_external_id, item FROM <table>`, then build the `StateApiModel`.
  Missing table → empty state. Missing schema or dataset → `StateLoadError`.
- `save`: `CREATE TABLE IF NOT EXISTS`, then **one** `MERGE` keyed on `asset_external_id`.
  Never delete rows.
- **Bind values as parameters.** Validate identifiers from the URI against the platform's
  rules, and quote them. Never format values into SQL.
- **Upserting backends receive only this run's updates.** Set a class attribute
  `upserts = True` on the backend, and in `state.save_state` change the HTTP check to:

  ```python
  if isinstance(backend, HttpStateBackend) or getattr(backend, "upserts", False):
  ```

  Then the `MERGE` only touches rows this run changed, so it can't revert a concurrent run's
  writes. Copy this line exactly: every table-backend PR makes the same edit, and identical
  edits merge without conflicts. Update the `save_state` docstring to match.

## URI schemes

| Backend | `state_file` | Extra | SDK |
| --- | --- | --- | --- |
| S3 | `s3://bucket/key` | `s3` | boto3 |
| GCS | `gs://bucket/key` | `gcs` | google-cloud-storage |
| Azure Blob | `abfss://container@account.dfs.core.windows.net/key` | `azure` | azure-storage-blob, azure-identity |
| Snowflake table | `snowflake://DATABASE.SCHEMA.TABLE` | `snowflake` | snowflake-connector-python |
| Snowflake stage | `snowflake://@DATABASE.SCHEMA.STAGE/path/state.json` | `snowflake` | snowflake-connector-python |
| Databricks table | `databricks://catalog.schema.table` | `databricks` | databricks-sdk |
| Databricks volume | `dbfs:/Volumes/catalog/schema/volume/path/state.json` | `databricks` | databricks-sdk |
| BigQuery table | `bigquery://project.dataset.table` | `bigquery` | google-cloud-bigquery |
| DuckDB / MotherDuck | not decided yet | | duckdb |

Notes:

- **Snowflake**: `@` marks a stage and mirrors Snowflake's own stage syntax. Connect with
  `snowflake.connector.connect()` and its default config resolution (`connections.toml`,
  `SNOWFLAKE_DEFAULT_CONNECTION_NAME`). Don't invent new `ORCHESTRA_*` credential variables.
- **Databricks**: `databricks-sdk` covers both the table (Statement Execution API) and the
  volume (Files API), and uses Databricks unified auth (`DATABRICKS_HOST` / `DATABRICKS_TOKEN`,
  `~/.databrickscfg` profiles, OAuth). The table backend also needs a SQL warehouse, read from
  `DATABRICKS_WAREHOUSE_ID`. That's compute, not location, so it stays out of the URI. On a
  cluster, `/Volumes/...` is FUSE-mounted, so a plain local path already works there.
- **BigQuery**: ADC, the same as GCS. Concurrent `MERGE`s on one table can fail with
  "could not serialize access". Retry those a few times.

## Checklist for a new backend

- [ ] `state_types.py`: enum member, config fields, `parse_<x>_uri`, a branch in
      `backend_config_from_state_location`
- [ ] `state_backends/<x>.py`: the backend
- [ ] `factory.py`: a lazy-import `match` arm that raises `RuntimeError` if a field is missing
- [ ] `logging.py`: the label
- [ ] `state.py`: the `upserts` line (table backends only)
- [ ] `pyproject.toml`: an optional extra, plus the SDK in `dev`. Run `uv lock`.
- [ ] `.github/workflows/ci.yaml`: add the SDK to the `uv pip install` list in the dbt v2 unit
      test job. That job doesn't use the `dev` extra, so the tests fail on import without it.
- [ ] Tests in **their own file**, `tests/unit/test_<x>_state_backend.py`. `test_state.py` is
      already 1,400+ lines, and parallel PRs conflict there. Cover:
      - URI parsing, valid and invalid
      - the URI routing to this backend through `resolve_state_backend_config`
      - load with a missing object or table returning empty state
      - load with a missing parent raising `StateLoadError`
      - round-trip save then load
      - credential errors and permission errors each mapped, with the right message
      - client setup errors wrapped in `StateLoadError` / `StateSaveError`
      - table backends: values bound as parameters, `upserts` set
      Mock the SDK client. There's no emulator for Snowflake, Databricks or BigQuery; DuckDB
      can be tested for real.
- [ ] `conftest.py`: if the backend reads an env var that could change which code path runs,
      `delenv` it in the autouse fixture. Azure's connection-string test was silently taking
      the wrong branch on developer machines until this was done.
- [ ] README: a section under **State backends** in the same shape as GCS and Azure (install,
      auth, what must already exist, a `pyproject.toml` example), and add the scheme to the
      `state_file` rows in the settings and priority tables.
- [ ] A live check against a real account before merge. Write the steps in the PR: first run
      (empty state), a second run that reuses nodes, a missing parent, bad credentials.
      Reviewers ask for this (#50).
- [ ] PR title `feat: add <X> state backend`.

## Parallel PRs

Every backend touches `state_types.py`, `factory.py`, `logging.py`, `pyproject.toml`,
`uv.lock` and the README. Expect small conflicts where lines are added next to each other.
Resolve them by keeping both sides, then run `uv lock` again. Don't hand-merge `uv.lock`.
