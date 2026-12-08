# Domera Platform

Domera is a local ELT prototype. Submit a PostgreSQL table refresh through FastAPI or the dashboard. A worker reads PostgreSQL through JDBC using PipeForge's Spark engine, then writes the snapshot through PipeForge's Delta sink. PostgreSQL snapshots go to the Spark `bronze` schema. Use `silver` for semantic models and `gold` for reports. The dashboard lists these Delta tables with schema and row previews.

## Start the demo

Run Docker Compose v2.17 or later from this directory. The build installs [PipeForge from GitHub](https://github.com/payamy/PipeForge) with pip at commit `98f849d` on `main`.

```bash
docker compose --profile demo up --build -d
python3 -m demo.load_warehouse
```

The Dockerfile also works with `docker build -t domera-platform .`. The first catalog request or refresh downloads the PostgreSQL JDBC and Delta Spark JARs from Maven and starts Spark.

Open [the dashboard](http://localhost:8000/) or [the interactive API docs](http://localhost:8000/docs). The optional Compose generator writes 1,000 simulated shopping sessions to `public.ecommerce_events` on first startup. Wait for the `generator` service to exit successfully before running the warehouse loader. The loader calls Domera's public API to refresh `bronze.ecommerce_events`, build eight Silver event models, and build `gold.daily_payment_report`.

The generator has its own image and source under `demo/generator`. Run `docker compose up -d platform` to start the platform without the generator.

The demo also loads `products.csv` and `merchants.csv` into `bronze.products` and `bronze.merchants`. To refresh just these tables, run `docker compose run --rm generator --catalog-only`, then `python3 -m demo.load_warehouse --catalog-only`. For a native run, set the PostgreSQL connection variables and run `.venv/bin/python -m demo.generator.main --catalog-only` for the first step.

## API

| Method | Path | Result |
| --- | --- | --- |
| GET | `/api/sources/postgres/profiles` | List configured PostgreSQL profile names |
| POST | `/api/sources/postgres/profiles` | Check and save a named connection |
| GET | `/api/sources/postgres/tables?profile=default` | List readable tables for the selected profile |
| POST | `/api/runs` | Queue a full refresh and return the run with HTTP 202 |
| GET | `/api/runs` | List the latest 50 runs |
| GET | `/api/runs/{id}` | Fetch one run |
| GET | `/api/delta/tables` | List Delta tables in the Bronze, Silver, and Gold schemas |
| GET | `/api/delta/tables/{name}?limit=25` | Preview the schema and up to 100 rows |
| POST | `/api/sql` | Run a read-only warehouse query with a JSON body containing `sql` and an optional `limit` |

```bash
curl -sS http://localhost:8000/api/runs \
  -H 'Content-Type: application/json' \
  -d '{"source_schema":"public","source_table":"ecommerce_events","target_table":"bronze.ecommerce_events"}'
```

Use the returned `id` to follow the run from `queued` to `running` and then `succeeded` or `failed`. For failed runs, view the exception with `docker compose logs platform`.

Each refresh replaces the named Bronze target with a snapshot of the source, including rows added, changed, or deleted since the previous run. Target names start with a lowercase letter and may contain lowercase letters, digits, and underscores. Previews show a sample without a guaranteed row order.

## Backend structure

- `domera/api.py` creates the FastAPI app, wires dependencies, and starts the run worker.
- `domera/endpoints/` defines routes, request and response schemas, and service dependencies.
- `domera/services/` contains connection management, model and run workflows, and warehouse operations.
- `domera/repositories/` contains the SQLite store, PostgreSQL connector, and Spark/Delta adapter.
- `domera/model_logic.py` validates SQL and validates and runs PySpark transformations.

The endpoint dependencies provide a place to resolve a future caller's tenant and identity. Services can enforce permissions before calling repositories, and repositories can scope data access to that tenant.

## Query the warehouse

Open **SQL Workspace** to browse the catalog and run read-only Spark SQL. Use qualified table names such as `bronze.ecommerce_events`, `silver.payment_completed`, and `gold.daily_payment_report`. Queries can join tables across layers. The workspace shows up to 100 rows per query. Press Ctrl+Enter or Cmd+Enter to run the query from the editor.

## Build layered models

The demo includes eight Silver event models. Each filters `bronze.ecommerce_events` to one event type, selects the relevant fields, and collapses identical redeliveries. The Gold report aggregates completed payments, failures, and refunds by day.

In **Ingestion**, load a PostgreSQL table into Delta. Open **Models**, choose a layer and name, and bind Delta inputs to aliases. **Save and build** materializes a Delta table named `silver.<name>` or `gold.<name>`. A model can use raw Delta tables and the outputs of previously built models.

For example, bind `silver.payment_completed` to the alias `payments` and build a SQL model named `gold / user_revenue`:

```sql
SELECT user_id, SUM(amount) AS gross_revenue FROM payments GROUP BY user_id
```

For the same aggregation in PySpark, bind `silver.payment_completed` to `payments` and use:

```python
result = payments.groupBy("user_id").agg(F.sum("amount").alias("gross_revenue"))
```

SQL models accept a read-only query over the bound aliases. PySpark models accept DataFrame transformation assignments using the aliases and supported functions under `F`. The last assignment must be `result`. Build upstream models before their dependents and rerun downstream builds when their input snapshots change.

The **Data lineage** tab shows the warehouse graph from PostgreSQL through Bronze, Silver, and Gold. Choose an output to focus on its upstream dependencies. Select any node to view its columns and sample records. Solid arrows use inputs from the last successful build or ingestion. Dashed arrows show planned inputs for models awaiting their first build. PostgreSQL nodes show the connection profile used for ingestion. Model definitions and queued build snapshots are persisted in SQLite.

| Method | Path | Result |
| --- | --- | --- |
| GET | `/api/models` | List saved model definitions |
| POST | `/api/models` | Save a model with `layer`, `name`, `language`, `inputs` (alias → Delta table), and `code` |
| POST | `/api/models/{target}/runs` | Queue a build using the saved definition |
| GET | `/api/lineage` | List upstream table relationships |

## Use your PostgreSQL tables

In **Ingestion**, click **Add** next to the PostgreSQL connection selector, enter the host, port, database, username, and password, and click **Test and save**. If you leave the profile name blank, Domera generates one from the database name. Domera checks the connection and stores it in the local SQLite database. Restrict access to this data directory and its backups because it contains PostgreSQL credentials. The profile listing returns names only.

Set `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGPASSWORD` to configure the `default` profile. You can also configure named profiles with `DOMERA_POSTGRES_PROFILES`. In a local Compose `.env` file, use a single-quoted JSON value.

```dotenv
DOMERA_POSTGRES_PROFILES='{"sales":{"host":"host.docker.internal","database":"sales","user":"reader","password":"replace-me"},"support":{"host":"host.docker.internal","port":5433,"database":"support","user":"reader","password":"replace-me"}}'
```

Profile names start with a lowercase letter, use lowercase letters, digits, and underscores, and are limited to 63 characters. `default` is reserved. The port defaults to `5432`. Each account needs schema usage and table read privileges, and each host must be reachable by the platform. Keep the local `.env` file private.

Run `docker compose up -d --build` after updating the Compose configuration. For native runs, set the same variables in the FastAPI process environment before startup. Select a connection profile in **Ingestion**, or pass `source_profile` in the `POST /api/runs` body. Requests that omit it use `default`. Runs from different profiles share the Bronze schema. Choose distinct target names to retain multiple snapshots.

The platform binds to localhost and runs one FastAPI process with one ELT worker. The `platform-data` volume persists the queue and, in demo mode, the embedded Spark catalog and Delta data. Queued runs resume on startup. A run interrupted during execution is marked failed and can be resubmitted. The demo PostgreSQL data lives in the separate `postgres-data` volume.

## Use your Spark metastore and warehouse

Set these variables in the FastAPI process environment or in Compose's `.env` file. Use the same values as your existing Spark setup.

| Variable | Purpose | Example |
| --- | --- | --- |
| `SPARK_METASTORE_URI` | Hive Metastore Thrift URI | `thrift://host.docker.internal:9083` |
| `SPARK_WAREHOUSE_LOCATION` | Spark warehouse URI | `s3a://my-bucket/warehouse` |
| `SPARK_EXTRA_PACKAGES` | Space-separated Maven coordinates for optional storage connectors | `org.apache.hadoop:hadoop-aws:3.3.4` |
| `SPARK_CONF_JSON` | Optional Spark settings as a JSON object with string values | `{"spark.hadoop.fs.s3a.endpoint":"http://host.docker.internal:9000","spark.hadoop.fs.s3a.path.style.access":"true"}` |

PipeForge writes and FastAPI previews use the same Spark session and qualified Hive table names. If a layer schema exists, new managed tables use its registered location. Domera creates missing layer schemas under the configured warehouse. Domera's Spark process needs network access to the metastore and read/write access to the storage locations recorded in the catalog. For a container, use metastore and storage addresses reachable from that container.

## Run FastAPI directly

With Python 3.11, Java 17, and a reachable PostgreSQL server, you can run the app outside Docker. Start in this directory.

```bash
python3.11 -m venv .venv
.venv/bin/pip install -r requirements.txt
PGHOST=localhost PGPORT=5432 PGDATABASE=domera PGUSER=domera PGPASSWORD=domera \
  SPARK_LOCAL_IP=127.0.0.1 .venv/bin/uvicorn domera.api:app
```

Set the connection variables for your database before starting Uvicorn. Native runs store data in `./data` by default. Set `DOMERA_DATA_DIR` to use another directory.

## Generate more demo events

```bash
docker compose run --rm generator --sessions 500
```

For a native run, set the PostgreSQL connection variables and run `.venv/bin/python -m demo.generator.main --sessions 500`. Pass `--initialize` to seed only an empty event table. The generator needs write access to `public.ecommerce_events` and permission to create it on first use. Run `python3 -m demo.load_warehouse` again to refresh Bronze and rebuild the Silver and Gold outputs. The loader accepts `--url` and `--profile`.
