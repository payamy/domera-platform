from typing import Annotated, Literal

from fastapi import APIRouter
from pydantic import BaseModel, Field

from domera.endpoints.dependencies import Workspace
from domera.endpoints.types import SourceName, TargetName

router = APIRouter()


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


@router.post("/api/runs", status_code=202, response_model=Run)
def submit_run(payload: RunRequest, service: Workspace):
    return service.submit_run(**payload.model_dump())


@router.get("/api/runs", response_model=list[Run])
def recent_runs(service: Workspace):
    return service.recent_runs()


@router.get("/api/runs/{job_id}", response_model=Run)
def run_status(job_id: str, service: Workspace):
    return service.run_status(job_id)


@router.get("/api/models")
def list_models(service: Workspace):
    return service.list_models()


@router.post("/api/models")
def save_model(payload: ModelDefinition, service: Workspace):
    return service.save_model(**payload.model_dump())


@router.post("/api/models/{target}/runs", status_code=202, response_model=Run)
def build_model(target: str, service: Workspace):
    return service.build_model(target)


@router.get("/api/lineage")
def lineage(service: Workspace):
    return service.lineage()
