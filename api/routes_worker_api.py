"""HTTPS enrollment and leased work for remote pipeline workers."""

import hashlib
from datetime import datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
import re
from secrets import token_urlsafe
from typing import Literal
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel, Field, StrictBool
from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from api.config import get_settings
from api.db import SessionLocal, get_db
from api.models import ApiWorker, Artifact, ExecutionTarget, Job, User
from api.routes_models import require_store
from api.services.compute_releases import desired_releases, releases_dir
from api.services.job_priority_settings import effective_job_priority_expression, resolve_job_priority_runtime_config
from api.services.matlab_code_versions import validate_commit
from api.services.project_deletion import resolve_project_location_paths
from api.services.project_locks import heartbeat_project_locks_for_job, release_project_locks_for_job
from api.services.users import get_current_user
from api.services.worker_instances import upsert_worker_instance
from worker.pipeline_run_executor import normalize_pipeline_run_payload
from worker.compute_release import valid_release_id

router = APIRouter(prefix="/worker-api/v1", tags=["worker-api"])
LEASE_SECONDS = 75


def now():
    return datetime.now(timezone.utc)


def target_engine(target):
    return (target.metadata_json or {}).get("worker_engine", "python")


def digest(secret):
    return hashlib.sha256(secret.encode()).hexdigest()


def require_https(request: Request):
    if request.url.scheme != "https":
        raise HTTPException(400, "The worker API requires HTTPS.")
    settings = get_settings()
    if not settings.worker_api_data_root or not settings.worker_api_results_root:
        raise HTTPException(503, "Configure the worker API storage roots first.")


class EnrollmentRequest(BaseModel):
    target_key: str = Field(pattern=r"^[a-z][a-z0-9-]{0,62}$")
    engine: Literal["python", "matlab"] = "python"
    memory_mib: int | None = Field(default=None, ge=512, le=524288)


class HostCapacity(BaseModel):
    host_cpu_count: int | None = Field(default=None, ge=1, le=32768)
    host_ram_mib: int | None = Field(default=None, ge=1, le=2**31 - 1)


class WorkerResources(HostCapacity):
    available_cpu_count: int | None = Field(default=None, ge=1, le=32768)
    cpu_limit_cores: float | None = Field(default=None, gt=0, le=32768)
    memory_limit_mib: int | None = Field(default=None, ge=1, le=2**31 - 1)


class Enroll(BaseModel):
    engine: Literal["python", "matlab"] = "python"
    code: str = Field(min_length=30, max_length=128)


class SetupRequest(Enroll):
    host_capacity: HostCapacity | None = None


class ClaimRequest(BaseModel):
    matlab_gpu_ready: StrictBool = False
    resources: WorkerResources | None = None


class Completion(BaseModel):
    status: Literal["done", "failed", "cancelled"]
    result: dict = Field(default_factory=dict)
    error: str = Field(default="", max_length=3000)


class ComputeReleaseStatus(BaseModel):
    ready: list[str] = Field(default_factory=list, max_length=256)
    error: str | None = Field(default=None, max_length=600)


def worker_identity(
    authorization: str = Header(default=""),
    _: None = Depends(require_https),
    db: Session = Depends(get_db),
):
    if not authorization.startswith("Bearer ") or len(authorization) > 160:
        raise HTTPException(401, "Worker authorization required.")
    worker = db.scalar(select(ApiWorker).where(
        ApiWorker.token_hash == digest(authorization[7:])
    ).with_for_update())
    if worker is None:
        raise HTTPException(401, "Invalid or revoked worker identity.")
    worker.last_seen_at = now()
    return worker


def report_worker(db, target, job=None, *, health=None):
    target.status = "offline" if health == "offline" else "online"
    if health == "offline":
        target.supports_gpu = False
    resources = (target.metadata_json or {}).get("https_worker_resources") or {}
    upsert_worker_instance(
        db, target=target, worker_instance="https-" + target.target_key,
        health=health or ("busy" if job else "idle"), current_job=job,
        last_job=None, last_job_status=None, error_text=None,
        host_cpu_count=resources.get("host_cpu_count"),
        available_cpu_count=resources.get("available_cpu_count"), current_job_cpu_cores=None,
        poll_interval_sec=5, now=now(),
    )


def finish(db, worker, job, status, error="", result=None):
    if job is not None and job.status in ("running", "cancelling"):
        job.status = status
        job.error_text = error or None
        job.finished_at = job.heartbeat_at = job.updated_at = now()
        job.result_json = {**(job.result_json or {}), **(result or {}), "status": status}
        release_project_locks_for_job(db, job_id=job.id)
    worker.finished_lease_id = worker.lease_id
    worker.job_id = worker.lease_id = worker.lease_expires_at = None


def expire(db, worker):
    if worker.lease_expires_at is not None and worker.lease_expires_at <= now():
        job = db.get(Job, worker.job_id, with_for_update=True) if worker.job_id else None
        finish(db, worker, job, "cancelled" if job and job.status == "cancelling" else "failed",
               "HTTPS worker lease expired. Submit a new run to retry.")
        report_worker(db, db.get(ExecutionTarget, worker.target_id), health="offline")
        return True
    return False


def reap_expired():
    with SessionLocal.begin() as db:
        for worker in db.scalars(select(ApiWorker).where(
            or_(ApiWorker.lease_expires_at <= now(), (
                ApiWorker.lease_id.is_(None)
                & (ApiWorker.last_seen_at <= now() - timedelta(seconds=35))
            ))
        ).with_for_update(skip_locked=True)):
            if not expire(db, worker):
                report_worker(db, db.get(ExecutionTarget, worker.target_id), health="offline")
            worker.last_seen_at = None


@router.post("/enrollment", dependencies=[Depends(require_https)])
def issue_enrollment(payload: EnrollmentRequest, db: Session = Depends(get_db),
                     user: User = Depends(get_current_user)):
    if user.role != "admin":
        raise HTTPException(403, "Administrator access required.")
    target = db.scalar(select(ExecutionTarget).where(ExecutionTarget.target_key == payload.target_key))
    if target is None:
        target = ExecutionTarget(
            target_key=payload.target_key, display_name=payload.target_key,
            target_kind="server", status="offline", supports_python=payload.engine == "python",
            supports_matlab=payload.engine == "matlab", supports_gpu=False,
            metadata_json={"worker_transport": "https", "worker_engine": payload.engine,
                           "python_pipeline_ready": payload.engine == "python",
                           "worker_autoscale_enabled": False, "worker_instances_desired": 1},
        )
        db.add(target)
        db.flush()
    elif (target.metadata_json or {}).get("worker_transport") != "https":
        raise HTTPException(409, "That key belongs to a different execution target.")
    if target_engine(target) != payload.engine:
        raise HTTPException(409, "That key belongs to a different pipeline engine.")
    worker = db.get(ApiWorker, target.id, with_for_update=True)
    if worker is None:
        worker = ApiWorker(target_id=target.id)
        db.add(worker)
    if worker.token_hash:
        raise HTTPException(409, "Revoke the current identity before enrolling again.")
    db.refresh(target, with_for_update=True)
    resources = (target.metadata_json or {}).get("https_worker_resources") or {}
    host_ram = resources.get("host_ram_mib")
    if payload.engine == "python" and payload.memory_mib is not None and host_ram and payload.memory_mib > host_ram:
        raise HTTPException(422, f"This worker reported {host_ram / 1024:.1f} GiB of RAM. Choose a lower limit.")
    if payload.engine == "python" and "memory_mib" in payload.model_fields_set:
        target.metadata_json = {**target.metadata_json, "https_worker_memory_mib": payload.memory_mib}
    code = token_urlsafe(32)
    worker.enrollment_hash = digest(code)
    worker.enrollment_expires_at = now() + timedelta(minutes=15)
    db.commit()
    return {"code": code, "target_id": target.id, "expires_in": 900}


def pending_enrollment(db, payload, *, lock=False):
    query = select(ApiWorker).where(
        ApiWorker.enrollment_hash == digest(payload.code)
    )
    worker = db.scalar(query.with_for_update() if lock else query)
    if worker is None or worker.enrollment_expires_at <= now():
        raise HTTPException(401, "Invalid or expired enrollment code.")
    target = db.get(ExecutionTarget, worker.target_id, with_for_update=lock)
    if target_engine(target) != payload.engine:
        raise HTTPException(409, "This enrollment code is for a different pipeline engine.")
    return worker, target


@router.get("/setup")
def setup_available(request: Request, user: User = Depends(get_current_user)):
    settings = get_settings()
    return {"available": bool(
        user.role == "admin" and request.url.scheme == "https"
        and settings.worker_api_data_root and settings.worker_api_results_root
    )}


@router.post("/setup", dependencies=[Depends(require_https)])
def preview_setup(payload: SetupRequest, db: Session = Depends(get_db)):
    _, target = pending_enrollment(db, payload, lock=payload.host_capacity is not None)
    if payload.host_capacity is not None:
        metadata = {**target.metadata_json, "https_worker_resources": payload.host_capacity.model_dump(exclude_none=True)}
        if target.metadata_json != metadata:
            target.metadata_json = metadata
            db.commit()
    return {
        "target_key": target.target_key,
        "engine": payload.engine,
        "memory_mib": (target.metadata_json or {}).get("https_worker_memory_mib"),
    }


@router.post("/enroll", dependencies=[Depends(require_https)])
def enroll(payload: Enroll, db: Session = Depends(get_db)):
    worker, target = pending_enrollment(db, payload, lock=True)
    token = token_urlsafe(32)
    worker.token_hash = digest(token)
    worker.enrollment_hash = worker.enrollment_expires_at = None
    db.commit()
    return {"token": token, "target_key": target.target_key, "engine": payload.engine}


@router.post("/targets/{target_id}/revoke", dependencies=[Depends(require_https)])
def revoke(target_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    if user.role != "admin":
        raise HTTPException(403, "Administrator access required.")
    worker = db.get(ApiWorker, target_id, with_for_update=True)
    if worker is None:
        raise HTTPException(404, "HTTPS worker not found.")
    expire(db, worker)
    if worker.job_id is not None:
        raise HTTPException(409, "Cancel the active pipeline and wait for it to stop before revoking the worker.")
    worker.token_hash = worker.enrollment_hash = worker.enrollment_expires_at = None
    worker.last_seen_at = None
    report_worker(db, db.get(ExecutionTarget, target_id), health="offline")
    db.commit()
    return {"revoked": True}


def registered_matlab_project(job):
    if job.project is None:
        raise ValueError("A MATLAB HTTPS run needs a registered project.")
    for location in sorted(job.project.locations, key=lambda item: not item.is_preferred):
        name, _ = resolve_project_location_paths(location)
        if name:
            project = Path(name).resolve()
            if project.is_file() and project.is_relative_to(Path(get_settings().worker_api_data_root).resolve()):
                return project
    raise ValueError("No registered MAT project is visible under the shared project root.")


def matlab_job_offer(db, job, root):
    project = registered_matlab_project(job)
    payload = normalize_pipeline_run_payload(db, job=job)
    reference = payload["pipeline_ref"]
    source = reference.get("pipeline_json_path") or reference.get("pipeline_bundle_uri") or reference.get("export_manifest_uri")
    if not source:
        raise ValueError("The MATLAB HTTPS worker needs a shared pipeline JSON file.")
    pipeline = Path(source).resolve(strict=True)
    if pipeline.is_dir():
        pipeline = (pipeline / "pipeline.json").resolve(strict=True)
    if not pipeline.is_file() or pipeline.suffix.lower() != ".json":
        raise ValueError("The MATLAB HTTPS worker needs a shared pipeline JSON file.")
    request = payload["run_request"]
    if request.get("ingest_raw_dataset"):
        raise ValueError("Raw ingestion requires a Linux storage worker.")
    gpu_mode = (job.params_json["run_request"].get("gpu") or {}).get("mode")
    request["gpu"] = {"mode": "force_gpu" if gpu_mode == "force_gpu" else "force_cpu"}
    execution = payload["execution"]
    return {
        "project": project.relative_to(root).as_posix(),
        "pipeline": pipeline.relative_to(root).as_posix(),
        "sha256": hashlib.sha256(pipeline.read_bytes()).hexdigest(),
        "canonical_root": root.as_posix(),
        "run_request": request,
        "execution": {
            "code_commit": validate_commit(execution["code_commit"]),
            "save_project": bool(execution.get("save_project", True)),
        },
    }


def job_offer(db, job, lease_id, engine):
    root = Path(get_settings().worker_api_data_root).resolve()
    lease = {"job_id": job.id, "lease_id": lease_id, "lease_seconds": LEASE_SECONDS, "engine": engine}
    if engine == "matlab":
        return {**lease, **matlab_job_offer(db, job, root)}
    params = job.params_json
    manifest = Path(params["project_ref"]["python_manifest_path"]).resolve(strict=True)
    pipeline = Path(params["pipeline_ref"]["pipeline_json_path"]).resolve(strict=True)
    if not manifest.is_file() or not pipeline.is_file():
        raise ValueError("Project manifest or pipeline snapshot is unavailable.")
    if job.project is None or not any(
        name and Path(name).resolve().with_suffix(".json") == manifest
        for name, _ in (resolve_project_location_paths(location) for location in job.project.locations)
    ):
        raise ValueError("The manifest must be the JSON companion of a registered project.")
    return {
        **lease, "manifest": manifest.relative_to(root).as_posix(), "pipeline": pipeline.relative_to(root).as_posix(),
        "sha256": params["pipeline_ref"]["sha256"], "run_request": params["run_request"],
        "compute_release": params["execution"].get("compute_release"),
    }


@router.post("/compute-releases")
def sync_compute_releases(payload: ComputeReleaseStatus, db: Session = Depends(get_db),
                          worker: ApiWorker = Depends(worker_identity)):
    target = db.get(ExecutionTarget, worker.target_id, with_for_update=True)
    if target_engine(target) != "python":
        raise HTTPException(403, "This identity is not a Python worker.")
    wanted = desired_releases(db, target)
    ready = sorted({item["sha256"] for item in wanted if item["sha256"] in payload.ready})
    metadata = {**target.metadata_json, "compute_releases_ready": ready, "compute_release_error": payload.error}
    if target.metadata_json != metadata:
        target.metadata_json = metadata
    # Claims and lease heartbeats remain the source of worker liveness.
    db.expire(worker, ["last_seen_at"])
    db.commit()
    return {"releases": wanted}


@router.get("/compute-releases/{sha}")
def download_compute_release(sha: str, range_header: str | None = Header(default=None, alias="Range"),
                             db: Session = Depends(get_db), worker: ApiWorker = Depends(worker_identity)):
    target = db.get(ExecutionTarget, worker.target_id)
    if not valid_release_id(sha) or not any(item["sha256"] == sha for item in desired_releases(db, target)):
        raise HTTPException(404, "Compute release not found for this worker.")
    path = releases_dir(require_store()) / (sha + ".zip")
    if path.resolve() != path or not path.is_file():
        raise HTTPException(404, "Compute release archive unavailable.")
    db.rollback()
    if not range_header:
        return FileResponse(path, media_type="application/zip", filename=sha + ".zip",
                            headers={"Accept-Ranges": "bytes"})
    # Support resumed downloads on Hub builds whose Starlette FileResponse predates ranges.
    size = path.stat().st_size
    requested = re.fullmatch(r"bytes=([0-9]{1,20})-([0-9]{0,20})", range_header)
    if not requested:
        raise HTTPException(416, "Request a single byte range.", headers={"Content-Range": f"bytes */{size}"})
    start = int(requested[1])
    end = min(int(requested[2]), size - 1) if requested[2] else size - 1
    if start > end:
        raise HTTPException(416, "Byte range unavailable.", headers={"Content-Range": f"bytes */{size}"})

    def content():
        with path.open("rb") as stream:
            stream.seek(start)
            remaining = end - start + 1
            while remaining and (chunk := stream.read(min(1024 * 1024, remaining))):
                remaining -= len(chunk)
                yield chunk

    return StreamingResponse(content(), status_code=206, media_type="application/zip", headers={
        "Accept-Ranges": "bytes", "Content-Range": f"bytes {start}-{end}/{size}",
        "Content-Length": str(end - start + 1),
    })


@router.post("/claim")
def claim(
    payload: ClaimRequest | None = None,
    db: Session = Depends(get_db),
    worker: ApiWorker = Depends(worker_identity),
):
    target = db.get(ExecutionTarget, worker.target_id, with_for_update=True)
    expire(db, worker)
    if worker.job_id is not None:
        raise HTTPException(409, "This identity already holds a lease.")
    engine = target_engine(target)
    target.supports_gpu = bool(engine == "matlab" and payload and payload.matlab_gpu_ready)
    if payload and payload.resources is not None:
        resources = payload.resources.model_dump(exclude_none=True)
        metadata = {**target.metadata_json, "https_worker_resources": {**resources, "runtime_reported": True}}
        if target.metadata_json != metadata:
            target.metadata_json = metadata
    if (target.metadata_json or {}).get("drain_new_jobs"):
        report_worker(db, target)
        db.commit()
        return {"job": None}
    priority = effective_job_priority_expression(resolve_job_priority_runtime_config(db))
    queue = select(Job).where(
        Job.status == "queued", Job.execution_target_id == target.id,
        Job.params_json["job_kind"].as_string() == "pipeline_run",
        Job.params_json["execution"]["engine"].as_string() == engine,
        Job.params_json["execution"]["worker_transport"].as_string() == "https",
    )
    gpu_mode = Job.params_json["run_request"]["gpu"]["mode"].as_string()
    if engine == "python":
        pinned = Job.params_json["execution"]["compute_release"].as_string()
        ready = (target.metadata_json or {}).get("compute_releases_ready") or []
        queue = queue.where(gpu_mode == "force_cpu", or_(pinned.is_(None), pinned.in_(ready)))
    elif not target.supports_gpu:
        queue = queue.where(func.coalesce(gpu_mode, "force_cpu") != "force_gpu")
    job = db.scalar(queue.order_by(priority.asc(), Job.created_at.asc()).limit(1).with_for_update(skip_locked=True))
    offer = None
    if job is not None:
        lease_id = uuid4()
        try:
            offer = job_offer(db, job, lease_id, engine)
        except (OSError, ValueError, KeyError) as error:
            job.status = "failed"
            job.error_text = str(error)
            job.finished_at = job.updated_at = now()
            release_project_locks_for_job(db, job_id=job.id)
            job = None
        else:
            worker.job_id, worker.lease_id = job.id, lease_id
            worker.lease_expires_at = now() + timedelta(seconds=LEASE_SECONDS)
            job.status = "running"
            job.resolved_mode = "server"
            job.result_json = {
                **(job.result_json or {}),
                "worker_runtime": {
                    "engine": engine,
                    "device": "gpu" if offer["run_request"]["gpu"]["mode"] == "force_gpu" else "cpu",
                    "transport": "https", "force_stop_supported": True,
                },
            }
            if offer.get("compute_release"):
                job.result_json["worker_runtime"]["compute_release"] = offer["compute_release"]
            job.started_at = job.heartbeat_at = job.updated_at = now()
    report_worker(db, target, job)
    db.commit()
    return {"job": offer}


def leased_job(db, worker, lease_id):
    if expire(db, worker):
        db.commit()
    if worker.lease_id != lease_id or not worker.job_id:
        raise HTTPException(409, "This worker does not hold that lease.")
    job = db.get(Job, worker.job_id, with_for_update=True)
    if job is None or job.status not in ("running", "cancelling"):
        raise HTTPException(409, "The job is no longer active.")
    return job


@router.post("/leases/{lease_id}/heartbeat")
def heartbeat(lease_id: UUID, db: Session = Depends(get_db), worker: ApiWorker = Depends(worker_identity)):
    job = leased_job(db, worker, lease_id)
    job.heartbeat_at = now()
    worker.lease_expires_at = now() + timedelta(seconds=LEASE_SECONDS)
    heartbeat_project_locks_for_job(db, job_id=job.id)
    report_worker(db, db.get(ExecutionTarget, worker.target_id), job)
    stop = job.status == "cancelling" or job.force_stop_requested_at is not None
    db.commit()
    return {"cancel": stop, "lease_seconds": LEASE_SECONDS}


@router.post("/leases/{lease_id}/complete")
def complete(lease_id: UUID, payload: Completion, db: Session = Depends(get_db),
             worker: ApiWorker = Depends(worker_identity)):
    if worker.finished_lease_id == lease_id:
        return {"recorded": True}
    job = leased_job(db, worker, lease_id)
    target = db.get(ExecutionTarget, worker.target_id)
    status = "cancelled" if job.status == "cancelling" else payload.status
    engine = target_engine(target)
    runtime = dict((job.result_json or {}).get("worker_runtime") or {})
    runtime.update(engine=engine, transport="https", force_stop_supported=True)
    runtime.setdefault("device", "cpu")
    if engine == "matlab":
        runtime["code_commit"] = job.params_json["execution"]["code_commit"]
    result = {"worker_runtime": runtime, "worker_instance": "https-" + target.target_key}
    if status == "done":
        root = (Path(get_settings().worker_api_results_root).resolve() / str(job.id) / str(lease_id)).resolve()
        expected = Path(get_settings().worker_api_results_root).resolve() / str(job.id) / str(lease_id)
        if root != expected:
            raise HTTPException(422, "Invalid artifact workspace.")
        result.update({k: payload.result[k] for k in ("name", "done", "total", "steps", "results", "run_id", "summary") if k in payload.result})
        result["artifacts"] = []
        for artifact in payload.result.get("artifacts", []):
            relative = PurePosixPath(artifact.get("path", ""))
            artifact_root = root
            if engine == "matlab" and artifact.get("scope") == "project":
                try:
                    artifact_root = registered_matlab_project(job).with_suffix("")
                except ValueError as exc:
                    raise HTTPException(422, str(exc)) from exc
            path = (artifact_root / relative).resolve()
            if relative.is_absolute() or not path.is_relative_to(artifact_root) or not path.is_file():
                raise HTTPException(422, "An artifact is outside the shared result workspace or unavailable.")
            kind = str(artifact.get("kind") or "file")[:80]
            result["artifacts"].append({"kind": kind, "path": str(path)})
            if engine == "matlab" and kind == "run_json":
                result["run_json_path"] = str(path)
            db.add(Artifact(job_id=job.id, artifact_kind=kind, uri=str(path), metadata_json={"source": "pipeline_run"}))
    if status == "cancelled" and job.force_stop_requested_at is not None:
        job.force_stopped_at = now()
    finish(db, worker, job, status, payload.error, result)
    report_worker(db, target)
    db.commit()
    return {"recorded": True}
