from typing import Annotated

from fastapi import Depends, Request

from domera.services.sources import SourceService
from domera.services.warehouse import WarehouseService
from domera.services.workspace import WorkspaceService


def source_service(request: Request) -> SourceService:
    return request.app.state.sources


def workspace_service(request: Request) -> WorkspaceService:
    return request.app.state.workspace


def warehouse_service(request: Request) -> WarehouseService:
    return request.app.state.warehouse


Sources = Annotated[SourceService, Depends(source_service)]
Workspace = Annotated[WorkspaceService, Depends(workspace_service)]
Warehouse = Annotated[WarehouseService, Depends(warehouse_service)]
