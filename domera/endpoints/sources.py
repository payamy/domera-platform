from typing import Annotated

from fastapi import APIRouter, Query
from pydantic import BaseModel, Field, SecretStr, field_validator

from domera.endpoints.dependencies import Sources
from domera.endpoints.types import SourceName, TargetName

router = APIRouter()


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


@router.get("/api/sources/postgres/profiles")
def source_profiles(service: Sources):
    return service.list_profiles()


@router.post("/api/sources/postgres/profiles", status_code=201)
def add_source_profile(payload: PostgresProfile, service: Sources):
    return service.add_profile(
        payload.name, payload.host, payload.port, payload.database,
        payload.user, payload.password.get_secret_value(),
    )


@router.get("/api/sources/postgres/preview")
def preview_source(
    service: Sources, profile: str, schema: SourceName, table: SourceName,
    limit: Annotated[int, Query(ge=1, le=100)] = 25,
):
    return service.preview(profile, schema, table, limit)


@router.get("/api/sources/postgres/tables")
def source_tables(service: Sources, profile: str = "default"):
    return service.tables(profile)
