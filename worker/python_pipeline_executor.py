"""Run the installed Detective Python engine with Hub-owned paths and options."""

import hashlib
import json
import os
from pathlib import Path

from sqlalchemy import select

from api.config import get_settings
from api.models import ExecutionTarget, Job, Project
from api.services.project_deletion import resolve_project_location_paths
from worker.executors.matlab_executor import MatlabCommandForcedStop, run_contained_command
from worker.pipeline_run_executor import (
    PipelineRunCancelled, attach_pipeline_run_artifacts, record_pipeline_process_scope,
    update_job_heartbeat,
)


def execute_python_pipeline(session, *, job):
    settings = get_settings()
    if not all((settings.python_pipeline_interpreter, settings.python_pipeline_data_root,
                settings.python_pipeline_workspace, settings.python_pipeline_weights)):
        raise ValueError("This worker has no configured Python pipeline runtime.")

    params = job.params_json
    root = Path(settings.python_pipeline_data_root).resolve(strict=True)
    workspace = Path(settings.python_pipeline_workspace).resolve(strict=True)
    manifest = Path(params["project_ref"]["python_manifest_path"]).resolve(strict=True)
    snapshot = Path(params["pipeline_ref"]["pipeline_json_path"]).resolve(strict=True)
    if not all(path.is_file() and path.is_relative_to(root) for path in (manifest, snapshot)):
        raise ValueError("Project and pipeline files must be on the worker's shared data volume.")
    project = session.get(Project, job.project_id)
    locations = project.locations if project is not None else []
    if not any(
        file_path and Path(file_path).resolve().with_suffix(".json") == manifest
        for file_path, _ in (resolve_project_location_paths(location) for location in locations)
    ):
        raise ValueError("The manifest must be the JSON companion of a registered project file.")

    document = snapshot.read_bytes()
    if hashlib.sha256(document).hexdigest() != params["pipeline_ref"]["sha256"]:
        raise ValueError("The submitted pipeline snapshot changed. Prepare a new run.")
    request = params["run_request"]
    device = {"force_cpu": "cpu", "force_gpu": "cuda"}[request["gpu"]["mode"]]
    if device == "cuda":
        target = session.get(ExecutionTarget, job.execution_target_id)
        if target is None or not target.supports_gpu:
            raise ValueError("The assigned worker has no GPU capability.")
    folder = workspace / str(job.id)
    folder.mkdir(mode=0o700, exist_ok=True)
    if folder.resolve().parent != workspace or folder.is_symlink():
        raise ValueError("The Python job workspace is invalid.")
    weights = Path(settings.python_pipeline_weights)
    if settings.python_pipeline_active_weights:
        active_weights = Path(settings.python_pipeline_active_weights).resolve()
        if active_weights.is_file():
            weights = active_weights
    run_file = folder / "request.json"
    run_file.write_text(json.dumps({
        "pipeline": json.loads(document), "project": str(manifest),
        "data_root": str(root), "targets": request["python_targets"],
        "frames": (request.get("selection") or {}).get("frames") or [],
        "device": device, "weights": str(weights.resolve()),
        "name": str(request.get("description") or "Python pipeline"),
    }), encoding="utf-8")
    stdout, stderr = folder / "stdout.log", folder / "stderr.log"
    runtime = {"engine": "python", "device": device, "force_stop_supported": True}

    def stop_requested():
        row = session.execute(select(Job.status, Job.force_stop_requested_at).where(Job.id == job.id)).one()
        session.commit()
        return row.status == "cancelling" or row.force_stop_requested_at is not None

    env = {key: value for key, value in os.environ.items() if key in {
        "PATH", "HOME", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "CUDA_VISIBLE_DEVICES",
        "OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "SYSTEMROOT",
    }}
    if device == "cpu":
        env["CUDA_VISIBLE_DEVICES"] = ""
    result = {}
    try:
        completed = run_contained_command(
            [settings.python_pipeline_interpreter, "-I", "-m", "detecdiv_explorer.hub_pipeline_worker", str(run_file)],
            cwd=str(folder), env=env, stdout_path=stdout, stderr_path=stderr,
            force_stop_callback=stop_requested,
            started_callback=lambda pid: record_pipeline_process_scope(session, job=job, pid=pid),
            heartbeat_callback=lambda: update_job_heartbeat(session, job=job),
            heartbeat_interval_sec=10.0, progress_callback=None,
        )
        if completed.returncode:
            raise RuntimeError(f"Python pipeline failed (exit {completed.returncode}) Ã‚Â· {completed.stderr.strip()[-1800:]}")
        result = json.loads((folder / "result.json").read_text(encoding="utf-8"))
        if result.get("status") != "completed":
            raise RuntimeError("The Python runtime did not report a completed run.")
    except MatlabCommandForcedStop as exc:
        raise PipelineRunCancelled("Python pipeline cancelled.") from exc
    finally:
        attach_pipeline_run_artifacts(session, job=job, result_json=result, stdout_path=stdout, stderr_path=stderr)
        session.commit()
    return {**result, "worker_runtime": runtime}
