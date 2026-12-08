from typing import Annotated

from fastapi import APIRouter, Path as PathParam, Query
from pydantic import BaseModel, Field

from domera.endpoints.dependencies import Warehouse

router = APIRouter()


class SqlRequest(BaseModel):
    sql: Annotated[str, Field(min_length=1, max_length=20000)]
    limit: Annotated[int, Field(ge=1, le=500)] = 100


@router.get("/api/delta/tables")
def delta_tables(service: Warehouse):
    return service.tables()


@router.post("/api/sql")
def run_sql(payload: SqlRequest, service: Warehouse):
    return service.query(payload.sql, payload.limit)


@router.get("/api/delta/tables/{name}")
def preview_table(
    name: Annotated[str, PathParam(min_length=1, max_length=255)],
    service: Warehouse,
    limit: Annotated[int, Query(ge=1, le=100)] = 25,
):
    return service.preview(name, limit)
