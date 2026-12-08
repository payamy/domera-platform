import os
from contextlib import asynccontextmanager
from pathlib import Path
from threading import Event, Thread

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from domera.endpoints import sources, warehouse, workspace
from domera.repositories.jobs import Jobs
from domera.repositories.warehouse import DeltaWarehouse
from domera.services.errors import Conflict, InvalidRequest, NotFound, ServiceError, Unavailable
from domera.services.sources import SourceService
from domera.services.warehouse import WarehouseService
from domera.services.workspace import WorkspaceService

static = Path(__file__).with_name("static")


@asynccontextmanager
async def lifespan(app):
    home = Path(os.getenv("DOMERA_DATA_DIR", "data")).resolve()
    delta = DeltaWarehouse(home)
    jobs = Jobs(home / "jobs.sqlite3")
    app.state.sources = SourceService(jobs)
    app.state.warehouse = WarehouseService(delta)
    app.state.workspace = WorkspaceService(jobs, app.state.sources, delta)

    stop = Event()
    worker = Thread(target=app.state.workspace.process_queue, args=(stop,), name="pipeforge-worker")
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()


app = FastAPI(title="Domera", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=static), name="static")
app.include_router(sources.router)
app.include_router(workspace.router)
app.include_router(warehouse.router)


@app.exception_handler(ServiceError)
def handle_service_error(request: Request, error: ServiceError):
    status = {InvalidRequest: 422, NotFound: 404, Conflict: 409, Unavailable: 503}
    return JSONResponse(status_code=status[type(error)], content={"detail": str(error)})


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(static / "index.html")
