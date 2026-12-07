from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from api.models import ExecutionTarget, Job, Pipeline, Project, User
from api.services.compute_releases import release_state, target_has_release
from api.schemas import (
    PipelineRunCreateRequest,
    PipelineRunPreflightIssue,
    PipelineRunPreflightResult,
)
from api.services.matlab_code_versions import pin_execution, versioned_target
from api.services.project_locks import (
    ProjectLockConflict,
    active_project_locks,
    create_server_job_lock,
)
from api.services.users import ensure_project_readable, user_can_edit_project

REQUESTED_MODES = {"auto", "server", "local"}
PIPELINE_REF_PATH_KEYS = ("pipeline_bundle_uri", "pipeline_json_path", "export_manifest_uri")


def python_pipeline_ready(target: ExecutionTarget) -> bool:
    return target.supports_python and (target.metadata_json or {}).get("python_pipeline_ready") is True


def https_matlab_target(target: ExecutionTarget) -> bool:
    metadata = target.metadata_json or {}
    return metadata.get("worker_transport") == "https" and metadata.get("worker_engine") == "matlab"


def requested_execution_target_id(payload: PipelineRunCreateRequest) -> UUID | None:
    """Accept the target in either the API field or the MATLAB client payload."""
    nested = (payload.execution or {}).get("execution_target_id")
    if payload.execution_target_id is not None:
        if nested and str(nested) != str(payload.execution_target_id):
            raise HTTPException(status_code=422, detail="Conflicting execution target IDs.")
        return payload.execution_target_id
    if not nested:
        return None
    try:
        return UUID(str(nested))
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=422, detail="Invalid execution target ID.") from exc


def normalized_pipeline_run_params(
    payload: PipelineRunCreateRequest,
    *,
    current_user: User,
    submitted_via: str,
) -> dict[str, Any]:
    project_ref = dict(payload.project_ref or {})
    pipeline_ref = dict(payload.pipeline_ref or {})
    run_request = dict(payload.run_request or {})
    execution = dict(payload.execution or {})
    client_context = dict(payload.client_context or {})

    if payload.project_id is not None:
        project_ref.setdefault("project_id", str(payload.project_id))
    if payload.pipeline_id is not None:
        pipeline_ref.setdefault("pipeline_id", str(payload.pipeline_id))
    requested_target_id = requested_execution_target_id(payload)
    if requested_target_id is not None:
        execution["execution_target_id"] = str(requested_target_id)

    execution.pop("worker_transport", None)
    execution.pop("compute_release", None)
    execution.setdefault("requested_mode", payload.requested_mode)
    execution.setdefault("allow_gui", False)
    execution.setdefault("interactive", False)
    execution.setdefault("save_project", payload.project_id is not None)

    client_context.setdefault("submitted_via", submitted_via)
    client_context["submitted_by_user_key"] = current_user.user_key
    client_context.pop("rerun_of_job_id", None)
    client_context.setdefault("schema", "pipeline_run_contract_v1")

    return {
        "job_kind": "pipeline_run",
        "project_ref": project_ref,
        "pipeline_ref": pipeline_ref,
        "run_request": run_request,
        "execution": execution,
        "client_context": client_context,
    }


def project_pipeline_run_resources(value: Any) -> dict[str, int]:
    """Validate explicit project defaults before copying them into a new job."""
    if not isinstance(value, dict):
        raise TypeError("Project pipeline_run_resources must be an object.")
    bounds = {"memory_mb": (512, 262144), "cpu_cores": (1, 36)}
    unknown = value.keys() - bounds.keys()
    if unknown:
        raise ValueError(
            "Unknown project pipeline_run_resources keys: "
            + ", ".join(sorted(str(key) for key in unknown))
            + "."
        )
    resources = {}
    for key, (minimum, maximum) in bounds.items():
        if key not in value:
            continue
        number = value[key]
        if (
            isinstance(number, bool)
            or not isinstance(number, int)
            or not minimum <= number <= maximum
        ):
            raise ValueError(
                f"Project pipeline_run_resources.{key} must be an integer "
                f"between {minimum} and {maximum}."
            )
        resources[key] = number
    return resources


def preflight_pipeline_run_request(
    session: Session,
    *,
    payload: PipelineRunCreateRequest,
    current_user: User,
    submitted_via: str = "hub_web",
    pinned_compute_release: str | None = None,
) -> PipelineRunPreflightResult:
    issues: list[PipelineRunPreflightIssue] = []
    pipeline = resolve_pipeline_for_request(session, payload=payload)
    requested_target_id = requested_execution_target_id(payload)
    target = session.get(ExecutionTarget, requested_target_id) if requested_target_id else None
    normalized = normalized_pipeline_run_params(
        payload,
        current_user=current_user,
        submitted_via=submitted_via,
    )
    classifier_scoped = payload.project_id is None and is_classifier_scoped_pipeline_run(normalized)
    project = (
        ensure_project_readable(session.get(Project, payload.project_id), current_user)
        if payload.project_id is not None
        else None
    )

    if payload.project_id is None and not classifier_scoped:
        issues.append(
            issue(
                "error",
                "project_required",
                "Projectless pipeline runs are only allowed for classifier-scoped runs.",
            )
        )

    if project is not None and project.status == "deleted":
        issues.append(
            issue("error", "project_deleted", "Deleted projects cannot receive pipeline runs.")
        )
    if project is not None and not user_can_edit_project(project, current_user):
        issues.append(
            issue(
                "error",
                "project_edit_required",
                "Project edit access is required to submit a run.",
            )
        )

    metadata = (project.metadata_json or {}) if project is not None else {}
    if "pipeline_run_resources" in metadata:
        try:
            resources = project_pipeline_run_resources(metadata["pipeline_run_resources"])
        except (TypeError, ValueError) as exc:
            issues.append(issue("error", "invalid_project_pipeline_run_resources", str(exc)))
        else:
            if resources:
                normalized["resources"] = resources
                normalized["client_context"]["resource_defaults_source"] = "project"

    project_ref = dict(normalized.get("project_ref") or {})
    if project is not None and str(project_ref.get("project_id") or "") != str(project.id):
        issues.append(
            issue(
                "error",
                "project_ref_mismatch",
                "project_ref.project_id must match the submitted project_id.",
                {
                    "project_id": str(project.id),
                    "project_ref_project_id": project_ref.get("project_id"),
                },
            )
        )

    pipeline_ref = dict(normalized.get("pipeline_ref") or {})
    if pipeline is not None:
        pipeline_ref.setdefault("pipeline_id", str(pipeline.id))
        if pipeline.pipeline_key:
            pipeline_ref.setdefault("pipeline_key", pipeline.pipeline_key)
        normalized["pipeline_ref"] = pipeline_ref

    if payload.pipeline_id is not None and pipeline is None:
        issues.append(
            issue("error", "pipeline_not_found", "Requested registry pipeline does not exist.")
        )
    if payload.pipeline_id is not None:
        pipeline_ref_id = str(pipeline_ref.get("pipeline_id") or "").strip()
        if pipeline_ref_id and pipeline_ref_id != str(payload.pipeline_id):
            issues.append(
                issue(
                    "error",
                    "pipeline_ref_mismatch",
                    "pipeline_ref.pipeline_id must match the submitted pipeline_id.",
                    {
                        "pipeline_id": str(payload.pipeline_id),
                        "pipeline_ref_pipeline_id": pipeline_ref_id,
                    },
                )
            )
    has_portable_pipeline_source = any(
        str(pipeline_ref.get(key) or "").strip() for key in PIPELINE_REF_PATH_KEYS
    )
    if (
        payload.pipeline_id is None
        and pipeline_ref.get("pipeline_key")
        and pipeline is None
        and not has_portable_pipeline_source
    ):
        issues.append(
            issue(
                "error",
                "pipeline_key_not_found",
                "pipeline_ref.pipeline_key does not match a registry pipeline.",
                {"pipeline_key": pipeline_ref.get("pipeline_key")},
            )
        )
    if payload.pipeline_id is None and not pipeline_ref_has_source(normalized):
        issues.append(
            issue(
                "error",
                "pipeline_source_required",
                "A prepared run must reference a registry pipeline or a portable pipeline source.",
            )
        )

    requested_mode = str(payload.requested_mode or "").strip()
    if requested_mode not in REQUESTED_MODES:
        issues.append(
            issue(
                "error",
                "invalid_requested_mode",
                "requested_mode must be one of auto, server, or local.",
                {"requested_mode": requested_mode},
            )
        )

    execution = dict(normalized.get("execution") or {})
    engine = execution.get("engine", "matlab")
    if engine not in ("matlab", "python"):
        issues.append(issue("error", "unsupported_pipeline_engine", "Choose MATLAB or Python."))
    if engine == "python":
        published_release = pinned_compute_release or release_state(session).get("active")
        if project is None or requested_mode == "local":
            issues.append(issue("error", "python_server_project_required", "Python Hub runs need a registered server project."))
        digest = pipeline_ref.get("sha256")
        if (
            not isinstance(digest, str) or len(digest) != 64
            or any(char not in "0123456789abcdef" for char in digest)
            or not pipeline_ref.get("pipeline_json_path")
        ):
            issues.append(issue("error", "python_pipeline_snapshot_required", "A Python pipeline needs a hashed JSON snapshot."))
        if not isinstance(project_ref.get("python_manifest_path"), str) or not project_ref["python_manifest_path"]:
            issues.append(issue("error", "python_manifest_required", "Choose a shared DetecDiv JSON project manifest."))
        python_request = normalized["run_request"]
        if not isinstance(python_request.get("python_targets"), list) or not python_request["python_targets"]:
            issues.append(issue("error", "python_scope_required", "Choose the FOVs and ROIs for the Python run."))
        gpu = python_request.get("gpu")
        if not isinstance(gpu, dict) or gpu.get("mode") not in ("force_cpu", "force_gpu"):
            issues.append(issue("error", "python_device_required", "Choose CPU or GPU for the Python run."))
        if requested_target_id is None:
            candidates = [
                candidate for candidate in session.scalars(
                    select(ExecutionTarget).where(ExecutionTarget.status == "online").order_by(ExecutionTarget.target_key)
                )
                if python_pipeline_ready(candidate)
                and (not isinstance(gpu, dict) or gpu.get("mode") != "force_gpu" or candidate.supports_gpu)
                and (not published_release or (candidate.metadata_json or {}).get("worker_transport") != "https"
                     or target_has_release(candidate, published_release))
            ]
            if len(candidates) == 1:
                target = candidates[0]
                execution["execution_target_id"] = str(target.id)
            else:
                issues.append(issue("error", "python_target_required", "Choose an online target with the Python pipeline runtime and requested device."))
        if target is not None and not python_pipeline_ready(target):
            issues.append(issue("error", "execution_target_lacks_python_pipeline", "The target has no Python pipeline runtime."))
        if pinned_compute_release and target is not None and (target.metadata_json or {}).get("worker_transport") != "https":
            issues.append(issue("error", "compute_release_target_required", "This run requires an HTTPS worker with its pinned compute release."))
        if target is not None and isinstance(gpu, dict) and gpu.get("mode") == "force_gpu" and not target.supports_gpu:
            issues.append(issue("error", "execution_target_lacks_gpu", "The Python pipeline requests a GPU."))
        if target is not None and (target.metadata_json or {}).get("worker_transport") == "https" and published_release:
            execution["compute_release"] = published_release
            if not target_has_release(target, published_release):
                issues.append(issue("error", "compute_release_not_ready", "The selected worker has not prepared the required compute release."))
        normalized["execution"] = execution
    if engine == "matlab" and target is not None and https_matlab_target(target):
        run = normalized["run_request"]
        gpu = run.get("gpu")
        if gpu is None:
            gpu = {}
        if (
            project is None or requested_mode == "local" or run.get("ingest_raw_dataset")
            or is_classifier_scoped_pipeline_run(normalized)
        ):
            issues.append(issue("error", "https_matlab_scope", "Choose a registered project pipeline without raw ingestion for this MATLAB HTTPS target."))
        if not isinstance(gpu, dict) or gpu.get("mode") not in (None, "module_default", "force_cpu", "force_gpu"):
            issues.append(issue("error", "matlab_device_invalid", "Choose CPU or GPU for this MATLAB pipeline."))
        elif gpu.get("mode") == "force_gpu" and (not target.supports_gpu or target.status != "online"):
            issues.append(issue("error", "execution_target_lacks_gpu", "The MATLAB worker has not confirmed GPU access."))
    if bool(execution.get("allow_gui")):
        issues.append(
            issue(
                "error",
                "gui_not_allowed",
                "Hub-submitted runs must not allow GUI execution.",
            )
        )
    if bool(execution.get("interactive")):
        issues.append(
            issue(
                "error",
                "interactive_not_allowed",
                "Hub-submitted runs must be non-interactive.",
            )
        )
    if requested_mode == "local" and requested_target_id is None:
        issues.append(
            issue(
                "warning",
                "local_mode_without_target",
                "Local mode is intended for client-side execution; "
                "hub workers normally use auto or server.",
            )
        )

    if requested_target_id is not None and target is None:
        issues.append(
            issue(
                "error",
                "execution_target_not_found",
                "Requested execution target does not exist.",
            )
        )
    elif target is not None:
        if target.status != "online":
            issues.append(
                issue(
                    "error" if engine == "python" else "warning",
                    "execution_target_not_online",
                    "Requested execution target is not currently online.",
                    {"target_status": target.status},
                )
            )
        runtime_kind = str(pipeline.runtime_kind if pipeline is not None else "").lower()
        needs_matlab = runtime_kind in {"matlab", "hybrid"} or pipeline is None
        if engine == "matlab" and needs_matlab and not target.supports_matlab:
            issues.append(
                issue(
                    "error",
                    "execution_target_lacks_matlab",
                    "Requested execution target does not support MATLAB runs.",
                    {"target_id": str(target.id)},
                )
            )

    if project is not None and not project.locations and not str(project_ref.get("project_mat_path") or "").strip():
        issues.append(
            issue(
                "error",
                "project_location_required",
                "Project has no registered server-visible location and no direct "
                "project_mat_path hint.",
            )
        )

    run_request = dict(normalized.get("run_request") or {})
    if bool(run_request.get("ingest_raw_dataset")):
        raw_paths = dict(run_request.get("paths") or {})
        raw_path = str(raw_paths.get("server_raw_data_path") or raw_paths.get("raw_data_path") or "").strip()
        if project is None:
            issues.append(issue("error", "raw_ingest_project_required", "Raw-dataset ingestion requires a project."))
        if not raw_path:
            issues.append(issue("error", "raw_ingest_path_required", "Raw-dataset ingestion requires a server raw-data path."))
        if requested_mode == "local":
            issues.append(issue("error", "raw_ingest_server_required", "Raw-dataset ingestion is only available to Hub server runs."))
    selected_nodes = run_request.get("selected_nodes")
    if selected_nodes is not None and not isinstance(selected_nodes, list):
        issues.append(
            issue(
                "error",
                "selected_nodes_must_be_list",
                "run_request.selected_nodes must be a list.",
            )
        )
    node_params = run_request.get("node_params")
    if node_params is not None and not isinstance(node_params, list):
        issues.append(
            issue(
                "error",
                "node_params_must_be_list",
                "run_request.node_params must be a list.",
            )
        )

    locks = active_project_locks(session, project_id=project.id) if project is not None else []
    if locks:
        issues.append(
            issue(
                "error",
                "project_locked",
                "Project already has an active write lock.",
                {"locks": [lock_summary(lock) for lock in locks]},
            )
        )

    can_submit = not any(item.severity == "error" for item in issues)
    return PipelineRunPreflightResult(
        can_submit=can_submit,
        project_id=project.id if project is not None else None,
        pipeline_id=pipeline.id if pipeline is not None else payload.pipeline_id,
        execution_target_id=target.id if engine == "python" and target is not None else requested_target_id,
        normalized_payload=normalized,
        issues=issues,
    )


def create_pipeline_run_job(
    session: Session,
    *,
    payload: PipelineRunCreateRequest,
    current_user: User,
    submitted_via: str = "hub_web",
    rerun_of_job: Job | None = None,
    record_submitter: bool = True,
) -> Job:
    preflight = preflight_pipeline_run_request(
        session,
        payload=payload,
        current_user=current_user,
        submitted_via=submitted_via,
        pinned_compute_release=(rerun_of_job.params_json.get("execution") or {}).get("compute_release")
        if rerun_of_job else None,
    )
    if not preflight.can_submit:
        issue_codes = {item.code for item in preflight.issues if item.severity == "error"}
        if "project_edit_required" in issue_codes:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Project edit access required",
            )
        if "project_locked" in issue_codes:
            lock_issue = next(
                (item for item in preflight.issues if item.code == "project_locked"),
                None,
            )
            locks = list((lock_issue.details or {}).get("locks") or []) if lock_issue else []
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={
                    "message": "Project is locked",
                    "locks": locks,
                },
            )
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "message": "Prepared pipeline run failed preflight.",
                "issues": [item.model_dump(mode="json") for item in preflight.issues],
            },
        )

    project = session.get(Project, payload.project_id) if payload.project_id is not None else None
    if payload.project_id is not None and project is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Project not found")

    execution = preflight.normalized_payload["execution"]
    if execution.get("engine") == "python":
        params = preflight.normalized_payload
        execution = {
            "engine": "python", "requested_mode": "server", "save_project": False,
            "allow_gui": False, "interactive": False,
        }
        if params["execution"].get("compute_release"):
            execution["compute_release"] = params["execution"]["compute_release"]
        params["execution"] = execution
        params["project_ref"] = {
            "project_id": str(project.id),
            "python_manifest_path": params["project_ref"]["python_manifest_path"],
        }
        params["pipeline_ref"] = {
            key: params["pipeline_ref"][key] for key in ("pipeline_json_path", "sha256")
        }
        params["run_request"] = {
            key: params["run_request"][key]
            for key in ("run_id", "description", "python_targets", "selection", "gpu")
            if key in params["run_request"]
        }
    else:
        preflight.normalized_payload["execution"] = pin_execution(session, execution)
    requested_target_id = requested_execution_target_id(payload)
    # Unspecified targets remain unassigned while queued. A compatible worker
    # selects itself atomically at claim time, so changing capacity elsewhere
    # does not require resubmitting the run or changing its pinned code SHA.
    if execution.get("engine") == "python":
        code_target_id = preflight.execution_target_id
        assigned_target = session.get(ExecutionTarget, code_target_id)
        if (assigned_target.metadata_json or {}).get("worker_transport") == "https":
            execution["worker_transport"] = "https"
    else:
        code_target_id = requested_target_id
        assigned_target = session.get(ExecutionTarget, code_target_id) if code_target_id else None
        if assigned_target and https_matlab_target(assigned_target):
            execution = preflight.normalized_payload["execution"]
            execution.pop("cancel_token_file", None)
            execution.update(engine="matlab", worker_transport="https")
            run_request = preflight.normalized_payload["run_request"]
            gpu = run_request.get("gpu") or {}
            run_request["gpu"] = {"mode": "force_gpu" if gpu.get("mode") == "force_gpu" else "force_cpu"}
        else:
            versioned_target(session, requested_target_id)
    context = dict(preflight.normalized_payload.get("client_context") or {})
    context["target_selection"] = "explicit" if requested_target_id else "automatic"
    if rerun_of_job is not None:
        context["rerun_of_job_id"] = str(rerun_of_job.id)
    preflight.normalized_payload["client_context"] = context
    if code_target_id:
        preflight.normalized_payload["execution"]["execution_target_id"] = str(code_target_id)
    else:
        preflight.normalized_payload["execution"].pop("execution_target_id", None)
    job = Job(
        project_id=payload.project_id,
        pipeline_id=preflight.pipeline_id,
        execution_target_id=code_target_id,
        requested_mode=payload.requested_mode,
        priority=payload.priority,
        requested_by=payload.requested_by or current_user.user_key,
        submitted_by_user_id=current_user.id if record_submitter else None,
        requested_from_host=payload.requested_from_host,
        params_json=preflight.normalized_payload,
        status="queued",
    )
    session.add(job)
    session.flush()
    if project is not None:
        try:
            execution = dict(preflight.normalized_payload.get("execution") or {})
            run_request = dict(preflight.normalized_payload.get("run_request") or {})
            create_server_job_lock(
                session,
                project_id=project.id,
                job=job,
                owner=current_user,
                holder_host=payload.requested_from_host,
                write_scope=str(execution.get("write_scope") or "project_update"),
                reason="pipeline_run",
                metadata_json={
                    "run_id": run_request.get("run_id"),
                    "requested_mode": payload.requested_mode,
                    "submitted_via": submitted_via,
                },
            )
        except ProjectLockConflict as exc:
            session.rollback()
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={
                    "message": "Project is locked",
                    "locks": [lock_summary(lock) for lock in exc.locks],
                },
            ) from exc

    session.commit()
    session.refresh(job)
    return job


def pipeline_ref_has_source(preflight: dict[str, Any]) -> bool:
    pipeline_ref = dict(preflight.get("pipeline_ref") or {})
    if str(pipeline_ref.get("pipeline_id") or "").strip():
        return True
    if str(pipeline_ref.get("pipeline_key") or "").strip():
        return True
    return any(str(pipeline_ref.get(key) or "").strip() for key in PIPELINE_REF_PATH_KEYS)


def is_classifier_scoped_pipeline_run(preflight: dict[str, Any]) -> bool:
    project_ref = dict(preflight.get("project_ref") or {})
    run_request = dict(preflight.get("run_request") or {})
    paths = dict(run_request.get("paths") or {})
    scope = str(project_ref.get("scope") or project_ref.get("type") or "").strip().lower()
    input_source = str(run_request.get("input_source") or "").strip().lower()
    has_classifier_ref = bool(
        str(project_ref.get("classifier_path") or "").strip()
        or str(project_ref.get("local_classifier_path") or "").strip()
        or str(paths.get("server_classifier_path") or "").strip()
        or str(paths.get("classifier_path") or "").strip()
    )
    return (
        pipeline_ref_has_source(preflight)
        and has_classifier_ref
        and (scope in {"classifier", "classi"} or "classifier" in input_source)
    )


def resolve_pipeline_for_request(
    session: Session,
    *,
    payload: PipelineRunCreateRequest,
) -> Pipeline | None:
    if payload.pipeline_id is not None:
        return session.get(Pipeline, payload.pipeline_id)
    pipeline_key = str((payload.pipeline_ref or {}).get("pipeline_key") or "").strip()
    if not pipeline_key:
        return None
    return session.scalars(select(Pipeline).where(Pipeline.pipeline_key == pipeline_key)).first()


def issue(
    severity: str,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
) -> PipelineRunPreflightIssue:
    return PipelineRunPreflightIssue(
        severity=severity,
        code=code,
        message=message,
        details=details or {},
    )


def lock_summary(lock) -> dict[str, Any]:
    return {
        "id": str(lock.id),
        "lock_kind": lock.lock_kind,
        "job_id": str(lock.job_id) if lock.job_id else None,
        "holder_key": lock.holder_key,
        "holder_host": lock.holder_host,
        "reason": lock.reason,
        "expires_at": lock.expires_at.isoformat() if lock.expires_at else None,
    }
