import json
import logging
import os
import re
from contextlib import asynccontextmanager
from pathlib import Path
from threading import Event, Thread
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Path as PathParam, Query, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, SecretStr, field_validator
from psycopg2 import OperationalError
from pyspark.errors import AnalysisException

from domera.jobs import Jobs
from domera.model_logic import DataFrameLogic, ModelError, sql_query
from domera.pipeline import DeltaWarehouse, PostgresSource, postgres_profiles

log = logging.getLogger(__name__)
static = Path(__file__).with_name("static")
TargetName = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,62}$")]
SourceName = Annotated[str, Field(min_length=1, max_length=63, pattern=r"^[^\x00]+$")]


class PostgresProfile(BaseModel):
    name: TargetName | None = None
    host: Annotated[str, Field(min_length=1, max_length=253, pattern=r"^[a-zA-Z0-9._:-]+$")]
    port: Annotated[int, Field(ge=1, le=65535)] = 5432
    database: SourceName
    user: SourceName
    password: SecretStr

    @field_validator("host", mode="before")
    @classmethod
    def normalize_host(cls, value):
        if isinstance(value, str):
            return value.strip().removeprefix("[").removesuffix("]")
        return value


class RunRequest(BaseModel):
    source_profile: TargetName = "default"
    source_schema: SourceName = "public"
    source_table: SourceName
    target_table: Annotated[str, Field(pattern=r"^(bronze\.)?[a-z][a-z0-9_]{0,62}$")]


class Run(BaseModel):
    id: str
    source_profile: str | None
    source_schema: str
    source_table: str
    target_table: str
    status: Literal["queued", "running", "succeeded", "failed"]
    submitted_at: str
    started_at: str | None
    finished_at: str | None
    error: str | None


class ModelDefinition(BaseModel):
    layer: Literal["silver", "gold"]
    name: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,37}$")]
    language: Literal["sql", "pyspark"]
    inputs: Annotated[dict[TargetName, Annotated[str, Field(min_length=1, max_length=255)]],
                      Field(min_length=1, max_length=20)]
    code: Annotated[str, Field(min_length=1, max_length=20000)]


class SqlRequest(BaseModel):
    sql: Annotated[str, Field(min_length=1, max_length=20000)]
    limit: Annotated[int, Field(ge=1, le=500)] = 100


def process_queue(jobs, profiles, warehouse, stop):
    while not stop.is_set():
        job = jobs.claim()
        if job is None:
            stop.wait(0.5)
            continue

        try:
            if job["model_spec"]:
                warehouse.build_model(json.loads(job["model_spec"]))
            else:
                source = profiles.get(job["source_profile"])
                if source is None:
                    jobs.finish(job["id"], "The PostgreSQL connection profile is no longer configured.")
                    continue
                warehouse.load(source, job["source_schema"], job["source_table"], job["target_table"])
        except (ModelError, AnalysisException) as exc:
            log.exception("Run %s failed", job["id"])
            error = str(exc).split("\n", 1)[0][:400]
            jobs.finish(job["id"], error if job["model_spec"] else "Could not read the source or write the Delta table.")
        except Exception:
            log.exception("Run %s failed", job["id"])
            jobs.finish(job["id"], "Could not complete the run. See the platform logs for details.")
        else:
            jobs.finish(job["id"])


@asynccontextmanager
async def lifespan(app):
    home = Path(os.getenv("DOMERA_DATA_DIR", "data")).resolve()
    warehouse = app.state.warehouse = DeltaWarehouse(home)
    jobs = app.state.jobs = Jobs(home / "jobs.sqlite3")
    profiles = app.state.postgres_profiles = {
        **{name: PostgresSource(settings) for name, settings in jobs.postgres_profiles().items()},
        **postgres_profiles(),
    }
    stop = Event()
    worker = Thread(target=process_queue, args=(jobs, profiles, warehouse, stop), name="pipeforge-worker")
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()


app = FastAPI(title="Domera", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=static), name="static")


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(static / "index.html")


@app.get("/api/sources/postgres/profiles")
def source_profiles(request: Request):
    return list(request.app.state.postgres_profiles)


@app.post("/api/sources/postgres/profiles", status_code=201)
def add_source_profile(payload: PostgresProfile, request: Request):
    profiles = request.app.state.postgres_profiles
    if payload.name in profiles:
        raise HTTPException(409, "A PostgreSQL profile with that name already exists.")
    settings = {
        "host": payload.host, "port": payload.port, "dbname": payload.database,
        "user": payload.user, "password": payload.password.get_secret_value(),
    }
    source = PostgresSource(settings)
    try:
        source.check_connection()
    except OperationalError as exc:
        failure = str(exc).lower()
        if "password authentication failed" in failure or "no password supplied" in failure:
            detail = "PostgreSQL rejected the username or password."
        elif "does not exist" in failure and "database" in failure:
            detail = "PostgreSQL could not find that database."
        elif "pg_hba.conf" in failure:
            detail = "PostgreSQL does not permit this connection. Check its client access rules."
        else:
            detail = "Domera could not reach PostgreSQL. Check the host, port, and network access."
        raise HTTPException(422, detail) from None

    jobs = request.app.state.jobs
    if payload.name is not None:
        name = payload.name
        if not jobs.add_postgres_profile(name, settings):
            raise HTTPException(409, "A PostgreSQL profile with that name already exists.")
    else:
        base = re.sub(r"[^a-z0-9_]+", "_", payload.database.lower()).strip("_")
        if not re.match(r"[a-z]", base):
            base = f"postgres_{base}".rstrip("_")
        name = base[:63]
        for suffix in range(2, 10002):
            if name not in profiles and jobs.add_postgres_profile(name, settings):
                break
            ending = f"_{suffix}"
            name = base[:63 - len(ending)] + ending
        else:
            raise HTTPException(409, "Choose a unique profile name.")
    profiles[name] = source
    return {"name": name}


@app.get("/api/sources/postgres/preview")
def preview_source(
    request: Request, profile: str, schema: SourceName, table: SourceName,
    limit: Annotated[int, Query(ge=1, le=100)] = 25,
):
    source = request.app.state.postgres_profiles.get(profile)
    if source is None:
        raise HTTPException(404, "PostgreSQL connection profile not found.")
    try:
        return source.preview(schema, table, limit)
    except Exception:
        raise HTTPException(503, "Could not preview the PostgreSQL table.") from None


@app.get("/api/sources/postgres/tables")
def source_tables(request: Request, profile: str = "default"):
    source = request.app.state.postgres_profiles.get(profile)
    if source is None:
        raise HTTPException(404, "PostgreSQL connection profile not found.")
    try:
        return source.tables()
    except Exception:
        log.exception("Could not list PostgreSQL tables")
        raise HTTPException(503, "Could not list PostgreSQL tables. Check the source connection.") from None


@app.post("/api/runs", status_code=202, response_model=Run)
def submit_run(payload: RunRequest, request: Request):
    if payload.source_profile not in request.app.state.postgres_profiles:
        raise HTTPException(404, "PostgreSQL connection profile not found.")
    target = payload.target_table
    if not target.startswith("bronze."):
        target = f"bronze.{target}"
    return request.app.state.jobs.submit(**payload.model_dump(exclude={"target_table"}), target_table=target)


@app.get("/api/runs", response_model=list[Run])
def recent_runs(request: Request):
    return request.app.state.jobs.recent()


@app.get("/api/runs/{job_id}", response_model=Run)
def run_status(job_id: str, request: Request):
    job = request.app.state.jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "Run not found.")
    return job


@app.get("/api/models")
def list_models(request: Request):
    return list(request.app.state.jobs.models().values())


@app.post("/api/models")
def save_model(payload: ModelDefinition, request: Request):
    target = f"{payload.layer}.{payload.name}"
    inputs = {
        alias: name if "." in name else f"bronze.{name}" for alias, name in payload.inputs.items()
    }
    allowed = {"bronze", "silver"} if payload.layer == "silver" else {"bronze", "silver", "gold"}
    if any(name.split(".", 1)[0] not in allowed or not name.split(".", 1)[1] for name in inputs.values()):
        raise HTTPException(422, "Choose an input from the same layer or an upstream layer.")
    try:
        if payload.language == "sql":
            sql_query(payload.code, payload.inputs)
        else:
            DataFrameLogic(payload.code, payload.inputs)
        return request.app.state.jobs.save_model({
            **payload.model_dump(), "inputs": inputs, "target_table": target,
        })
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None


@app.post("/api/models/{target}/runs", status_code=202, response_model=Run)
def build_model(target: str, request: Request):
    jobs = request.app.state.jobs
    model = jobs.models().get(target)
    if model is None:
        raise HTTPException(404, "Model not found.")
    return jobs.submit(model["layer"], model["name"], target, model_spec=model)


@app.get("/api/lineage")
def lineage(request: Request):
    return request.app.state.jobs.lineage()


@app.get("/api/delta/tables")
def delta_tables(request: Request):
    try:
        return request.app.state.warehouse.tables()
    except Exception:
        log.exception("Could not list Delta tables")
        raise HTTPException(503, "Could not list Delta tables. Check the Spark catalog connection.") from None


@app.post("/api/sql")
def run_sql(payload: SqlRequest, request: Request):
    try:
        return request.app.state.warehouse.query(payload.sql, payload.limit)
    except (ModelError, AnalysisException, ValueError) as exc:
        raise HTTPException(422, str(exc).split("\n", 1)[0][:400]) from None
    except Exception:
        log.exception("SQL query failed")
        raise HTTPException(503, "Could not run the query. See the platform logs for details.") from None


@app.get("/api/delta/tables/{name}")
def preview_table(
    name: Annotated[str, PathParam(min_length=1, max_length=255)],
    request: Request,
    limit: Annotated[int, Query(ge=1, le=100)] = 25,
):
    warehouse = request.app.state.warehouse
    try:
        preview = warehouse.preview(name, limit)
    except Exception:
        log.exception("Could not preview Delta table %s", name)
        raise HTTPException(503, "Could not read the Delta table. See the platform logs for details.") from None
    if preview is None:
        raise HTTPException(404, "Delta table not found.")
    return preview
