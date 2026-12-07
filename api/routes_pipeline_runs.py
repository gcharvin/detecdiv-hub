from uuid import UUID
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from api.db import get_db
from api.models import Job, Project, User
from api.schemas import (
    PipelineRunCreateRequest,
    PipelineRunPreflightResult,
    PipelineRunSummary,
    PipelineRunUpdateRequest,
)
from api.services.pipeline_runs import create_pipeline_run_job, preflight_pipeline_run_request
from api.services.project_locks import release_project_locks_for_job
from api.services.users import (
    ensure_project_readable,
    get_current_identity,
    get_current_user,
    project_access_filter,
    user_can_edit_project,
)
from worker.pipeline_run_executor import write_cancel_token


router = APIRouter(prefix="/pipeline-runs", tags=["pipeline-runs"])


def ensure_verified_run_operator(job: Job, user: User, identity) -> None:
    if job.submitted_by_user_id is None:
        return
    if isinstance(identity, tuple) and identity[1] != "session":
        raise HTTPException(401, "Sign in to the Hub to manage this run.")
    if user.role not in {"admin", "service"} and job.submitted_by_user_id != user.id:
        raise HTTPException(403, "Only the submitter or a Hub administrator can manage this run.")


@router.post("/{job_id}/force-stop", response_model=PipelineRunSummary)
def force_stop_pipeline_run(
    job_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    identity: tuple[User, str] = Depends(get_current_identity),
) -> Job:
    # Serialize with worker completion; the API never signals a host process.
    job = db.get(Job, job_id, with_for_update=True, populate_existing=True)
    if job is None or (job.params_json or {}).get("job_kind") != "pipeline_run":
        raise HTTPException(status_code=404, detail="Pipeline run not found")
    if job.project_id is not None:
        project = ensure_project_readable(db.get(Project, job.project_id), current_user)
        if not user_can_edit_project(project, current_user):
            raise HTTPException(status_code=403, detail="Project edit access required")
    elif current_user.role not in {"admin", "service"}:
        raise HTTPException(status_code=404, detail="Pipeline run not found")
    ensure_verified_run_operator(job, current_user, identity)
    if job.status not in {"running", "cancelling"}:
        raise HTTPException(status_code=409, detail=f"Cannot force-stop a {job.status} pipeline run")
    runtime = (job.result_json or {}).get("worker_runtime") or {}
    if runtime.get("force_stop_supported") is not True:
        raise HTTPException(
            status_code=409,
            detail="This execution has no isolated process scope. An updated worker is required for new runs.",
        )
    if job.force_stop_requested_at is None:
        job.force_stop_requested_at = datetime.now(timezone.utc)
        job.force_stop_requested_by = current_user.user_key
        job.force_stop_requested_by_user_id = current_user.id
        job.status = "cancelling"
        job.updated_at = job.force_stop_requested_at
    # Keep locks, allocations, and the worker heartbeat until confirmed exit.
    db.commit()
    db.refresh(job)
    return job


@router.get("", response_model=list[PipelineRunSummary])
def list_pipeline_runs(
    project_id: UUID | None = None,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
) -> list[Job]:
    stmt = (
        select(Job)
        .where(Job.params_json.contains({"job_kind": "pipeline_run"}))
        .order_by(Job.created_at.desc())
    )
    if project_id is not None:
        ensure_project_readable(db.get(Project, project_id), current_user)
        stmt = stmt.where(Job.project_id == project_id)
    elif current_user.role not in {"admin", "service"}:
        readable_project_ids = (
            select(Project.id)
            .where(Project.status != "deleted")
            .where(project_access_filter(current_user))
        )
        stmt = stmt.where(Job.project_id.in_(readable_project_ids))
    return list(db.scalars(stmt))


@router.post("", response_model=PipelineRunSummary, status_code=status.HTTP_201_CREATED)
def create_pipeline_run(
    payload: PipelineRunCreateRequest,
    db: Session = Depends(get_db),
    identity: tuple[User, str] = Depends(get_current_identity),
) -> Job:
    current_user, identity_mode = identity
    return create_pipeline_run_job(
        db,
        payload=payload,
        current_user=current_user,
        submitted_via="hub_web",
        record_submitter=identity_mode == "session",
    )


@router.post(
    "/submit-prepared",
    response_model=PipelineRunSummary,
    status_code=status.HTTP_201_CREATED,
)
def submit_prepared_pipeline_run(
    payload: PipelineRunCreateRequest,
    db: Session = Depends(get_db),
    identity: tuple[User, str] = Depends(get_current_identity),
) -> Job:
    current_user, identity_mode = identity
    return create_pipeline_run_job(
        db,
        payload=payload,
        current_user=current_user,
        submitted_via="local_client",
        record_submitter=identity_mode == "session",
    )


@router.post("/preflight", response_model=PipelineRunPreflightResult)
def preflight_pipeline_run(
    payload: PipelineRunCreateRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
) -> PipelineRunPreflightResult:
    return preflight_pipeline_run_request(
        db,
        payload=payload,
        current_user=current_user,
        submitted_via="local_client",
    )


@router.get("/{job_id}", response_model=PipelineRunSummary)
def get_pipeline_run(
    job_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
) -> Job:
    job = db.get(Job, job_id)
    if job is None or (job.params_json or {}).get("job_kind") != "pipeline_run":
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pipeline run not found")
    if job.project_id is not None:
        ensure_project_readable(db.get(Project, job.project_id), current_user)
    elif current_user.role not in {"admin", "service"}:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pipeline run not found")
    return job


@router.post("/{job_id}/cancel", response_model=PipelineRunSummary)
def cancel_pipeline_run(
    job_id: UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    identity: tuple[User, str] = Depends(get_current_identity),
) -> Job:
    job = db.get(Job, job_id, with_for_update=True)
    if job is None or (job.params_json or {}).get("job_kind") != "pipeline_run":
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pipeline run not found")
    if job.project_id is not None:
        project = ensure_project_readable(db.get(Project, job.project_id), current_user)
        if not user_can_edit_project(project, current_user):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Project edit access required",
            )
    elif current_user.role not in {"admin", "service"}:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pipeline run not found")

    ensure_verified_run_operator(job, current_user, identity)
    if job.status in {"done", "failed"}:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Cannot cancel a {job.status} pipeline run",
        )
    if job.status == "cancelled":
        return job

    now = datetime.now(timezone.utc)
    result_json = dict(job.result_json or {})
    result_json["status"] = "cancelling" if job.status == "running" else "cancelled"
    result_json["message"] = "Cancellation requested by user."
    result_json["cancel_requested_at"] = now.isoformat()
    result_json["cancel_requested_by"] = current_user.user_key
    result_json["cancel_requested_by_user_id"] = str(current_user.id)
    job.result_json = result_json

    if job.status == "queued":
        job.status = "cancelled"
        job.finished_at = now
        job.heartbeat_at = now
        release_project_locks_for_job(db, job_id=job.id)
    else:
        job.status = "cancelling"
        job.heartbeat_at = now
        execution = (job.params_json or {}).get("execution") or {}
        if execution.get("worker_transport") != "https":
            write_cancel_token(job)

    job.updated_at = now
    db.commit()
    db.refresh(job)
    return job


@router.patch("/{job_id}", response_model=PipelineRunSummary)
def update_pipeline_run(
    job_id: UUID,
    payload: PipelineRunUpdateRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    identity: tuple[User, str] = Depends(get_current_identity),
) -> Job:
    job = db.get(Job, job_id)
    if job is None or (job.params_json or {}).get("job_kind") != "pipeline_run":
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pipeline run not found")
    if job.status in {"running", "cancelling"}:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Running pipeline runs cannot be edited",
        )
    saved_execution = (job.params_json or {}).get("execution") or {}
    if saved_execution.get("worker_transport") == "https":
        raise HTTPException(status_code=409, detail="Prepare and submit a new run to change an HTTPS pipeline.")
    if saved_execution.get("engine") == "python" or (
        payload.execution is not None and "engine" in payload.execution
        and payload.execution["engine"] != "matlab"
    ):
        raise HTTPException(status_code=409, detail="Prepare and submit a new run to change a Python pipeline.")
    current_project_id = payload.project_id or job.project_id
    if current_project_id is not None:
        project = ensure_project_readable(db.get(Project, current_project_id), current_user)
        if not user_can_edit_project(project, current_user):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Project edit access required",
            )
    elif current_user.role not in {"admin", "service"}:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pipeline run not found")

    ensure_verified_run_operator(job, current_user, identity)
    if payload.project_id is not None:
        job.project_id = payload.project_id
    if payload.pipeline_id is not None:
        job.pipeline_id = payload.pipeline_id
    if payload.execution_target_id is not None:
        from api.services.matlab_code_versions import versioned_target
        job.execution_target_id = versioned_target(db, payload.execution_target_id)
    if payload.requested_mode is not None:
        job.requested_mode = payload.requested_mode
    if payload.priority is not None:
        job.priority = payload.priority
    if payload.requested_by is not None:
        job.requested_by = payload.requested_by
    if payload.requested_from_host is not None:
        job.requested_from_host = payload.requested_from_host

    params_json = dict(job.params_json or {})
    params_json["job_kind"] = "pipeline_run"
    if payload.project_ref is not None:
        merged = dict(params_json.get("project_ref") or {})
        merged.update(payload.project_ref)
        params_json["project_ref"] = merged
    if payload.pipeline_ref is not None:
        merged = dict(params_json.get("pipeline_ref") or {})
        merged.update(payload.pipeline_ref)
        params_json["pipeline_ref"] = merged
    if payload.run_request is not None:
        merged = dict(params_json.get("run_request") or {})
        merged.update(payload.run_request)
        params_json["run_request"] = merged
    if payload.execution is not None:
        merged = dict(params_json.get("execution") or {})
        merged.update(payload.execution)
        merged.pop("worker_transport", None)
        from api.services.matlab_code_versions import pin_execution
        params_json["execution"] = pin_execution(db, merged)
    if payload.client_context is not None:
        merged = dict(params_json.get("client_context") or {})
        merged.update(payload.client_context)
        params_json["client_context"] = merged
    execution = dict(params_json.get("execution") or {})
    if execution.get("code_commit"):
        from api.services.matlab_code_versions import versioned_target
        job.execution_target_id = versioned_target(db, job.execution_target_id)
        execution["execution_target_id"] = str(job.execution_target_id)
        params_json["execution"] = execution
    job.params_json = params_json

    db.commit()
    db.refresh(job)
    return job
