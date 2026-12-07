"""Permission-scoped diagnostic, corrected rerun and bug-report workflows."""

import json
import re
from copy import deepcopy
from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from api.config import get_settings
from api.db import get_db
from api.models import Job, Project, RunBugReport, User
from api.routes_pipeline_runs import get_pipeline_run
from api.schemas import AssistantChatResponse, HubBaseModel, PipelineRunCreateRequest, PipelineRunSummary
from api.services.pipeline_runs import create_pipeline_run_job
from api.services.qwen_assistant import AssistantUnavailableError, ask_qwen
from api.services.users import get_current_identity, project_access_filter, user_can_edit_project

router = APIRouter(prefix="/run-support", tags=["run support"])
ADMIN_ROLES = {"admin", "service"}
TERMINAL_STATES = {"done", "failed", "cancelled"}
ReportStatus = Literal["open", "in_progress", "resolved"]
PositiveIndex = Annotated[int, Field(strict=True, ge=1)]


def signed_in_user(identity: Annotated[tuple[User, str], Depends(get_current_identity)]) -> User:
    user, mode = identity
    if mode != "session":
        raise HTTPException(401, "Sign in to the Hub to use run support.")
    return user


RunSupportUser = Annotated[User, Depends(signed_in_user)]
Database = Annotated[Session, Depends(get_db)]


class RunCorrection(HubBaseModel):
    model_config = ConfigDict(extra="forbid")

    description: str | None = Field(default=None, max_length=400)
    device: Literal["force_cpu", "force_gpu"] | None = None
    frames: list[PositiveIndex] | None = Field(default=None, max_length=10000)
    channels: list[PositiveIndex] | None = Field(default=None, max_length=256)


class DiagnosticTurn(HubBaseModel):
    question: str = Field(max_length=400)
    answer: str = Field(max_length=800)


class DiagnosticQuestion(HubBaseModel):
    question: str = Field(min_length=1, max_length=1500)
    history: list[DiagnosticTurn] = Field(default_factory=list, max_length=3)


class ReportRequest(HubBaseModel):
    description: str = Field(min_length=1, max_length=4000)


class ReportUpdate(HubBaseModel):
    status: ReportStatus


class ReportSummary(HubBaseModel):
    id: UUID
    job_id: UUID | None
    reporter_key: str
    description: str
    evidence: dict
    status: ReportStatus
    created_at: datetime
    updated_at: datetime


_SECRET = re.compile(
    r"(?i)(bearer\s+|(?:password|api[_-]?key|access[_-]?token|refresh[_-]?token|token|secret)"
    r"""["']?\s*[:=]\s*["']?)[^\s"',;&]+|https?://[^\s/@:]+:[^\s/@]+@"""
)


def excerpt(value, limit: int) -> str:
    return _SECRET.sub(lambda match: (match[1] or "") + "[redacted]", str(value or "")[:limit])


def mapping(value) -> dict:
    return value if isinstance(value, dict) else {}


def selection_excerpt(value) -> list:
    return [item for item in value[:80] if type(item) is int] if isinstance(value, list) else []


def run_evidence(job: Job) -> dict:
    inputs = job.params_json or {}
    execution = mapping(inputs.get("execution"))
    request = mapping(inputs.get("run_request"))
    selection = mapping(request.get("selection"))
    result = job.result_json or {}
    runtime = mapping(result.get("worker_runtime"))
    progress = mapping(result.get("progress"))
    logs = []
    for kind in ("stderr", "stdout"):
        recent = progress.get(f"recent_{kind}")
        if isinstance(recent, list):
            logs.extend(f"{kind}: {excerpt(line, 240)}" for line in recent[-4:])
    return {
        "job_id": str(job.id),
        "project_id": str(job.project_id) if job.project_id else None,
        "run_id": excerpt(request.get("run_id"), 160),
        "status": job.status,
        "engine": excerpt(execution.get("engine", "matlab"), 20),
        "device": excerpt(mapping(request.get("gpu")).get("mode"), 24),
        "code_commit": excerpt(execution.get("code_commit"), 64),
        "compute_release": excerpt(execution.get("compute_release") or runtime.get("compute_release"), 64),
        "pipeline_snapshot": excerpt(mapping(inputs.get("pipeline_ref")).get("sha256"), 64),
        "execution_target_id": str(job.execution_target_id) if job.execution_target_id else None,
        "frames": selection_excerpt(selection.get("frames")),
        "channels": selection_excerpt(selection.get("channels")),
        "step": excerpt(progress.get("current_step") or progress.get("phase"), 180),
        "progress_at": excerpt(progress.get("updated_at"), 45),
        "heartbeat_at": job.heartbeat_at.isoformat() if job.heartbeat_at else None,
        "error": excerpt(job.error_text, 800),
        "logs": logs,
    }


def rerun_unavailable(job: Job, user: User, db: Session) -> str:
    if user.role not in ADMIN_ROLES and job.submitted_by_user_id != user.id:
        return "Only the verified submitter or a Hub administrator can rerun this job."
    project = db.get(Project, job.project_id) if job.project_id else None
    if project is None or project.status == "deleted" or not user_can_edit_project(project, user):
        return "An editable project is required."
    if job.status not in TERMINAL_STATES:
        return "This run must finish before it can be rerun."
    execution = (job.params_json or {}).get("execution") or {}
    if execution.get("engine") == "python" and not execution.get("compute_release"):
        return "The Python run has no pinned compute release. Prepare a new run in Detective."
    if execution.get("engine", "matlab") == "matlab" and not execution.get("code_commit"):
        return "The MATLAB run has no pinned code version. Prepare a new run in Detective."
    return ""


def corrected_run(job: Job, correction: RunCorrection) -> PipelineRunCreateRequest:
    inputs = job.params_json
    original_execution = inputs.get("execution") or {}
    engine = original_execution.get("engine", "matlab")
    if correction.channels is not None and engine == "python":
        raise HTTPException(422, "Choose Python pipeline channels in Detective's pipeline editor.")
    request = deepcopy(mapping(inputs.get("run_request")))
    if request.get("ingest_raw_dataset"):
        raise HTTPException(422, "Prepare a new run in Detective to repeat raw-data ingestion.")
    request.pop("paths", None)
    request.pop("control", None)
    request["run_id"] = f"rerun-{uuid4().hex}"
    if engine == "matlab":
        request["run_policy"] = "restart"
    if correction.description is not None:
        request["description"] = correction.description
    if correction.device is not None:
        request["gpu"] = {"mode": correction.device}
    for key in ("frames", "channels"):
        value = getattr(correction, key)
        if value is not None:
            request["selection"] = {**mapping(request.get("selection")), key: value}
    return PipelineRunCreateRequest(
        project_id=job.project_id,
        pipeline_id=job.pipeline_id,
        execution_target_id=job.execution_target_id,
        requested_mode="server",
        project_ref=inputs.get("project_ref") or {},
        pipeline_ref=inputs.get("pipeline_ref") or {},
        run_request=request,
        execution={
            "engine": engine,
            "code_commit": original_execution.get("code_commit"),
            "save_project": bool(original_execution.get("save_project", True)),
        },
    )


@router.get("/runs")
def my_runs(db: Database, user: RunSupportUser) -> list[dict]:
    statement = (
        select(Job)
        .join(Project, Project.id == Job.project_id)
        .where(
            Job.submitted_by_user_id == user.id,
            Job.params_json["job_kind"].as_string() == "pipeline_run",
            Project.status != "deleted",
            project_access_filter(user),
        )
        .order_by(Job.created_at.desc())
        .limit(100)
    )
    return [
        {"id": job.id, "status": job.status, "created_at": job.created_at, "project": job.project.project_name}
        for job in db.scalars(statement)
    ]


@router.get("/runs/{job_id}")
def inspect_run(job_id: UUID, db: Database, user: RunSupportUser) -> dict:
    job = get_pipeline_run(job_id, db, user)
    return {"evidence": run_evidence(job), "rerun_unavailable": rerun_unavailable(job, user, db)}


@router.post("/runs/{job_id}/diagnose", response_model=AssistantChatResponse)
def diagnose_run(job_id: UUID, payload: DiagnosticQuestion, db: Database, user: RunSupportUser):
    evidence = run_evidence(get_pipeline_run(job_id, db, user))
    message = json.dumps({
        "question": payload.question,
        "conversation": [turn.model_dump() for turn in payload.history],
        "run_evidence": evidence,
    }, ensure_ascii=False)
    try:
        reply = ask_qwen(settings=get_settings(), message=message, mode="run_diagnostic")
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except AssistantUnavailableError:
        lines = [f"Recorded run status: {evidence['status']}."]
        if evidence["step"]:
            lines.append(f"Last recorded step: {evidence['step']}.")
        if evidence["progress_at"]:
            lines.append(f"Latest progress event: {evidence['progress_at']}.")
        if evidence["error"]:
            lines.append(f"Recorded error: {evidence['error']}")
        lines.append("Qwen is unavailable. These details come from the Hub's run record.")
        return AssistantChatResponse(answer="\n".join(lines), model="hub-evidence")
    return AssistantChatResponse(answer=reply.answer, model=reply.model)


@router.post("/runs/{job_id}/rerun", response_model=PipelineRunSummary, status_code=201)
def rerun(job_id: UUID, correction: RunCorrection, db: Database, user: RunSupportUser) -> Job:
    job = get_pipeline_run(job_id, db, user)
    if user.role not in ADMIN_ROLES and job.submitted_by_user_id != user.id:
        raise HTTPException(403, "Only the verified submitter or a Hub administrator can rerun this job.")
    unavailable = rerun_unavailable(job, user, db)
    if unavailable:
        raise HTTPException(409, unavailable)
    return create_pipeline_run_job(
        db, payload=corrected_run(job, correction), current_user=user,
        submitted_via="run_support", rerun_of_job=job,
    )


@router.post("/runs/{job_id}/reports", response_model=ReportSummary, status_code=201)
def report_problem(job_id: UUID, payload: ReportRequest, db: Database, user: RunSupportUser) -> RunBugReport:
    job = get_pipeline_run(job_id, db, user)
    description = excerpt(payload.description.strip(), 4000)
    if not description:
        raise HTTPException(422, "Describe the problem before submitting.")
    statement = insert(RunBugReport).values(
        job_id=job.id, reporter_id=user.id, reporter_key=user.user_key,
        description=description, evidence=run_evidence(job), status="open",
    )
    db.execute(statement.on_conflict_do_nothing(index_elements=["job_id", "reporter_id"]))
    report = db.scalars(select(RunBugReport).where(
        RunBugReport.job_id == job.id, RunBugReport.reporter_id == user.id,
    )).one()
    if report.description != description:
        raise HTTPException(409, "You already reported this run. Open My reports to see its status.")
    db.commit()
    return report


@router.get("/reports", response_model=list[ReportSummary])
def list_reports(
    db: Database, user: RunSupportUser, admin: bool = False,
    status: ReportStatus | None = None, offset: Annotated[int, Query(ge=0)] = 0,
) -> list[RunBugReport]:
    if admin and user.role not in ADMIN_ROLES:
        raise HTTPException(403, "Hub administrator access required.")
    statement = select(RunBugReport)
    if not admin:
        statement = statement.where(RunBugReport.reporter_id == user.id)
    if status is not None:
        statement = statement.where(RunBugReport.status == status)
    return list(db.scalars(statement.order_by(RunBugReport.created_at.desc(), RunBugReport.id).offset(offset).limit(30)))


@router.patch("/reports/{report_id}", response_model=ReportSummary)
def update_report(report_id: UUID, payload: ReportUpdate, db: Database, user: RunSupportUser) -> RunBugReport:
    if user.role not in ADMIN_ROLES:
        raise HTTPException(403, "Hub administrator access required.")
    report = db.get(RunBugReport, report_id, with_for_update=True)
    if report is None:
        raise HTTPException(404, "Report not found.")
    report.status = payload.status
    report.reviewed_by_user_id = user.id
    db.commit()
    db.refresh(report)
    return report
