import asyncio
from contextlib import asynccontextmanager, suppress
import logging
import socket
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import text

from api.config import get_settings
from api.db import SessionLocal
from api.routes_acquisition_sessions import router as acquisition_sessions_router
from api.routes_assistant import router as assistant_router
from api.routes_auth import router as auth_router
from api.routes_backup import router as backup_router
from api.routes_compute_releases import router as compute_releases_router
from api.routes_dashboard import router as dashboard_router
from api.routes_execution_targets import router as execution_targets_router
from api.routes_experiments import router as experiments_router
from api.routes_external_systems import router as external_systems_router
from api.routes_indexing import router as indexing_router
from api.routes_jobs import router as jobs_router
from api.routes_matlab_code import router as matlab_code_router
from api.routes_micromanager_ingest import router as micromanager_ingest_router
from api.routes_migrations import router as migrations_router
from api.routes_pipeline_runs import router as pipeline_runs_router
from api.routes_legacy_matlab import router as legacy_matlab_router
from api.routes_pipelines import router as pipelines_router
from api.routes_projects import groups_router, storage_roots_router, users_router
from api.routes_projects import router as projects_router
from api.routes_raw_datasets import router as raw_datasets_router
from api.routes_run_support import router as run_support_router
from api.routes_storage import router as storage_router
from api.routes_models import router as models_router
from api.routes_worker_api import reap_expired, router as worker_api_router
from api.schemas import HealthResponse
from api.services.runtime_version import get_runtime_version_info
from api.services.system_storage import collect_disk_usage, configured_disk_paths

settings = get_settings()


async def reap_worker_leases():
    while True:
        try:
            await asyncio.to_thread(reap_expired)
        except Exception:
            logging.getLogger(__name__).exception("Could not reap expired HTTPS worker leases.")
        await asyncio.sleep(15)


@asynccontextmanager
async def lifespan(_app):
    task = asyncio.create_task(reap_worker_leases()) if settings.worker_api_data_root and settings.worker_api_results_root else None
    try:
        yield
    finally:
        if task:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


app = FastAPI(title=settings.app_name, version="0.1.0", lifespan=lifespan)
app.include_router(matlab_code_router)
app.include_router(auth_router)
app.include_router(assistant_router)
app.include_router(backup_router)
app.include_router(acquisition_sessions_router)
app.include_router(experiments_router)
app.include_router(migrations_router)
app.include_router(micromanager_ingest_router)
app.include_router(projects_router)
app.include_router(raw_datasets_router)
app.include_router(groups_router)
app.include_router(users_router)
app.include_router(storage_roots_router)
app.include_router(storage_router)
app.include_router(external_systems_router)
app.include_router(execution_targets_router)
app.include_router(jobs_router)
app.include_router(pipeline_runs_router)
app.include_router(run_support_router)
app.include_router(legacy_matlab_router)
app.include_router(pipelines_router)
app.include_router(indexing_router)
app.include_router(dashboard_router)
app.include_router(worker_api_router)
app.include_router(models_router)
app.include_router(compute_releases_router)

STATIC_DIR = Path(__file__).resolve().parent / "static"


@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    database_status = "ok"
    database_message = None
    try:
        with SessionLocal() as session:
            session.execute(text("SELECT 1"))
    except Exception as exc:  # pragma: no cover - defensive health probe
        database_status = "error"
        database_message = str(exc)
    version = get_runtime_version_info()
    disk_usage = collect_disk_usage(
        configured_disk_paths(settings.disk_monitor_paths),
        warning_threshold_percent=settings.disk_warning_threshold_percent,
    )
    return HealthResponse(
        database_status=database_status,
        database_message=database_message,
        hostname=socket.gethostname(),
        deployment_version=version.get("deployment_version"),
        version_source=version.get("version_source"),
        code_fingerprint=version.get("code_fingerprint"),
        disk_warning_threshold_percent=settings.disk_warning_threshold_percent,
        disk_usage=disk_usage,
    )


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/web/dashboard.html")


@app.get("/web/", include_in_schema=False)
def web_home() -> RedirectResponse:
    return RedirectResponse(url="/web/dashboard.html")


@app.get("/web", include_in_schema=False)
def web_root() -> RedirectResponse:
    return RedirectResponse(url="/web/dashboard.html")


app.mount("/web", StaticFiles(directory=STATIC_DIR, html=True), name="web")
