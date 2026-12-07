"""Run a Python or native Windows MATLAB worker using only the Hub HTTPS API and shared files."""

import argparse
from getpass import getpass
import hashlib
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
from tempfile import TemporaryDirectory
import tomllib
from threading import Thread
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener

from worker.executors.matlab_executor import (
    MatlabCommandForcedStop, build_matlab_batch_command, run_contained_command,
)
from worker.compute_release import HOCT_MANIFEST, WEIGHTS
from worker.compute_sync import START_MODULE, release_directory, sync_forever
from worker.https_resources import worker_resources
from worker.matlab_pipeline_command import build_pipeline_matlab_entrypoint
from worker.path_mappings import WorkerPathMapping, map_payload_path_fields


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class WorkerClient:
    def __init__(self, base_url, ca_file=None):
        url = urlsplit(base_url)
        if url.scheme != "https" or not url.hostname or url.username or url.password or url.query or url.fragment:
            raise ValueError("Enter the HTTPS Hub URL.")
        self.url = base_url.rstrip("/") + "/worker-api/v1/"
        self.base_url, self.ca_file = base_url, ca_file
        self.opener = build_opener(ProxyHandler({}), NoRedirect(), HTTPSHandler(context=ssl.create_default_context(cafile=ca_file)))
        self.token = None

    def post(self, path, body=None):
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        req = Request(self.url + path, json.dumps(body or {}).encode(), headers, method="POST")
        with self.opener.open(req, timeout=6) as response:
            return json.load(response)


def shared_file(root, relative):
    path = (root / relative).resolve(strict=True)
    if not path.is_file() or not path.is_relative_to(root):
        raise ValueError("A Hub file is outside the shared project directory.")
    return path


def checked_snapshot(path, expected):
    snapshot = path.read_bytes()
    if hashlib.sha256(snapshot).hexdigest() != expected:
        raise ValueError("The pipeline snapshot changed.")
    return snapshot


def execute_python(args, offer, folder, stop_requested):
    manifest = shared_file(args.data_root, offer["manifest"])
    snapshot = checked_snapshot(shared_file(args.data_root, offer["pipeline"]), offer["sha256"])
    request = offer["run_request"]
    if request["gpu"]["mode"] != "force_cpu":
        raise ValueError("This HTTPS worker supports CPU Python runs.")
    weights = args.active_weights if args.active_weights and args.active_weights.is_file() else args.weights
    release = offer.get("compute_release")
    command = [str(args.python), "-I", "-B"]
    installed = {}
    if release:
        directory = release_directory(args.identity.parent / "compute-releases", release)
        installed["tools"] = list(json.loads((directory / "release.json").read_text())["tools"])
        if "cellposesam" in installed["tools"]:
            weights = directory / WEIGHTS
        if "hoctmodel" in installed["tools"]:
            installed["hoct_release"] = str(directory / HOCT_MANIFEST)
        command.extend(["-c", START_MODULE, str(directory / "python")])
    else:
        command.extend(["-m", "detecdiv_explorer.hub_pipeline_worker"])
    run_file = folder / "request.json"
    run_file.write_text(json.dumps({
        "pipeline": json.loads(snapshot), "project": str(manifest), "data_root": str(args.data_root),
        "targets": request["python_targets"], "frames": (request.get("selection") or {}).get("frames") or [],
        "device": "cpu", "weights": str(weights.resolve()), "name": request.get("description") or "Python pipeline",
        **installed,
    }), encoding="utf-8")
    env = {key: value for key, value in os.environ.items() if key in {
        "PATH", "HOME", "LANG", "LC_ALL", "LD_LIBRARY_PATH",
        "OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "SYSTEMROOT",
    }}
    env["CUDA_VISIBLE_DEVICES"] = ""
    finished = run_contained_command(
        [*command, str(run_file)],
        env=env, cwd=str(folder), heartbeat_callback=None, progress_callback=None,
        heartbeat_interval_sec=5, stdout_path=folder / "stdout.log", stderr_path=folder / "stderr.log",
        force_stop_callback=stop_requested, started_callback=None,
    )
    if finished.returncode:
        raise RuntimeError(finished.stderr.strip()[-1800:] or f"Python exited {finished.returncode}")
    result = json.loads((folder / "result.json").read_text(encoding="utf-8"))
    if result.get("status") != "completed":
        raise RuntimeError("The Python runtime did not report completion.")
    for artifact in result["artifacts"]:
        artifact["path"] = Path(artifact["path"]).resolve().relative_to(folder).as_posix()
    return result


def release_commit(repo):
    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True, timeout=10,
        ).stdout.strip()

    commit = git("rev-parse", "HEAD")
    if git("status", "--porcelain", "--untracked-files=all", "--ignored"):
        raise ValueError("The local DetecDiv release must be a clean Git checkout.")
    return commit


def matlab_environment():
    return {key: value for key, value in os.environ.items() if not key.upper().startswith(("DETECDIV_HUB_", "PG"))}


def verify_matlab_gpu(matlab):
    probe = "d=gpuDevice; assert(gather(sum(gpuArray(single([2 3 5]))))==10); disp(d.Name);"
    with TemporaryDirectory(prefix="detecdiv-gpu-") as directory:
        folder = Path(directory)
        deadline = monotonic() + 60
        try:
            completed = run_contained_command(
                [str(matlab), "-wait", "-batch", probe], env=matlab_environment(), cwd=directory,
                heartbeat_callback=None, progress_callback=None, heartbeat_interval_sec=5,
                stdout_path=folder / "stdout.log", stderr_path=folder / "stderr.log",
                force_stop_callback=lambda: monotonic() >= deadline, started_callback=None,
            )
        except MatlabCommandForcedStop as exc:
            raise RuntimeError("MATLAB GPU verification timed out.") from exc
    if completed.returncode:
        detail = completed.stderr.strip() or completed.stdout.strip()
        raise RuntimeError(f"MATLAB GPU verification failed. {detail[-1200:]}")
    print(f"MATLAB GPU verified: {completed.stdout.strip()}", flush=True)


def execute_matlab(args, offer, folder, stop_requested):
    project = shared_file(args.data_root, offer["project"])
    pipeline = shared_file(args.data_root, offer["pipeline"])
    checked_snapshot(pipeline, offer["sha256"])
    if offer["execution"]["code_commit"] != release_commit(args.matlab_repo):
        raise ValueError("The job's pinned DetecDiv release is not installed on this worker.")

    mapping = WorkerPathMapping(offer["canonical_root"], str(args.data_root))
    request = map_payload_path_fields(offer["run_request"], (mapping,))
    mode = request["gpu"]["mode"]
    if mode not in ("force_cpu", "force_gpu") or (mode == "force_gpu" and args.device != "gpu"):
        raise ValueError("This worker is not configured for the requested MATLAB device.")
    result_path = folder / "result.json"
    payload = {
        "job_kind": "pipeline_run", "job_id": offer["job_id"],
        "project_ref": {"project_mat_path": str(project)},
        "pipeline_ref": {"pipeline_json_path": str(pipeline)},
        "run_request": request,
        "execution": {
            "requested_mode": "server", "allow_gui": False, "interactive": False,
            "save_project": offer["execution"]["save_project"], "result_json_path": str(result_path),
            "worker_path_mappings": [{"source": mapping.source, "target": mapping.target}],
        },
    }
    run_file = folder / "request.json"
    run_file.write_text(json.dumps(payload), encoding="utf-8")
    entrypoint = build_pipeline_matlab_entrypoint(run_file, matlab_max_threads=None, work_dir=folder)
    env = matlab_environment()
    if mode == "force_gpu":
        entrypoint = "gpuDevice; " + entrypoint
    else:
        env["CUDA_VISIBLE_DEVICES"] = ""
    command = build_matlab_batch_command(str(args.matlab_repo), entrypoint, matlab_command=str(args.matlab))
    command.insert(1, "-wait")
    completed = run_contained_command(
        command, env=env, cwd=str(folder), heartbeat_callback=None, progress_callback=None,
        heartbeat_interval_sec=5, stdout_path=folder / "stdout.log", stderr_path=folder / "stderr.log",
        force_stop_callback=stop_requested, started_callback=None,
    )
    result = json.loads(result_path.read_text(encoding="utf-8")) if result_path.is_file() else {}
    if completed.returncode or result.get("status") != "done":
        raise RuntimeError(result.get("error") or completed.stderr.strip()[-1800:] or completed.stdout.strip()[-1800:]
                           or f"MATLAB did not report completion (exit {completed.returncode}).")
    artifacts = []
    project_folder = project.with_suffix("")
    for artifact in result.get("artifacts", []):
        path = Path(artifact["path"]).resolve()
        if path.is_relative_to(project_folder):
            artifacts.append({"kind": artifact["kind"], "path": path.relative_to(project_folder).as_posix(), "scope": "project"})
        elif path.is_relative_to(folder):
            artifacts.append({"kind": artifact["kind"], "path": path.relative_to(folder).as_posix()})
    return {"run_id": result["run_id"], "summary": result.get("summary", {}), "artifacts": artifacts}


def execute_offer(client, args, offer):
    lease = "leases/" + offer["lease_id"]
    deadline = monotonic() + offer["lease_seconds"] - 12
    next_ping = 0.0
    cancel = False

    def stop_requested():
        nonlocal deadline, next_ping, cancel
        if monotonic() >= deadline:
            return True
        if monotonic() < next_ping:
            return cancel
        next_ping = monotonic() + 5
        try:
            state = client.post(lease + "/heartbeat")
        except HTTPError as error:
            if error.code in (401, 403, 409):
                return True
        except (URLError, TimeoutError, OSError):
            pass
        else:
            deadline = monotonic() + state["lease_seconds"] - 12
            cancel = state["cancel"]
        return cancel or monotonic() >= deadline

    status, error, result = "failed", "", {}
    try:
        job_root = args.workspace / offer["job_id"]
        job_root.mkdir(mode=0o700, exist_ok=True)
        if job_root.resolve().parent != args.workspace or job_root.is_symlink():
            raise ValueError("Invalid job workspace.")
        folder = job_root / offer["lease_id"]
        folder.mkdir(mode=0o700)
        if offer.get("engine", "python") != args.engine:
            raise ValueError("This worker received a job for a different engine.")
        runner = execute_matlab if args.engine == "matlab" else execute_python
        result = runner(args, offer, folder, stop_requested)
        result["artifacts"].extend([
            {"kind": "stdout_log", "path": "stdout.log"}, {"kind": "stderr_log", "path": "stderr.log"},
        ])
        status = "done"
    except MatlabCommandForcedStop:
        status, error = ("cancelled", "Cancelled by Hub.") if cancel else ("failed", "Worker lease lost.")
    except (OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError) as exc:
        error = str(exc)[-3000:]

    while True:
        try:
            client.post(lease + "/complete", {"status": status, "result": result, "error": error})
            print(f"{offer['job_id']} {status}", flush=True)
            return
        except HTTPError as exc:
            if exc.code in (401, 403, 409):
                return
            if exc.code == 422 and status == "done":
                status, result, error = "failed", {}, "The Hub could not verify the shared result files."
        except (URLError, TimeoutError, OSError):
            pass
        if monotonic() >= deadline:
            return
        sleep(2)


PATH_OPTIONS = ("identity", "ca_file", "data_root", "workspace", "python", "weights", "matlab", "matlab_repo", "active_weights")
TEXT_OPTIONS = ("hub", "engine", "device")


def read_worker_config(path):
    with path.open("rb") as file:
        values = tomllib.load(file)
    unknown = values.keys() - set(PATH_OPTIONS + TEXT_OPTIONS)
    if unknown:
        raise ValueError("Unknown worker configuration keys: " + ", ".join(sorted(unknown)))
    for key, value in values.items():
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{key} must be a nonempty string.")
        if key in PATH_OPTIONS:
            values[key] = path.parent / Path(value).expanduser()
    return values


def parse_worker_args(argv=None):
    config_option = argparse.ArgumentParser(add_help=False)
    config_option.add_argument("--config", type=Path)
    config_args, _ = config_option.parse_known_args(argv)
    parser = argparse.ArgumentParser(description=__doc__, parents=[config_option])
    parser.add_argument("--hub")
    parser.add_argument("--enroll", action="store_true")
    parser.add_argument("--engine", choices=("python", "matlab"), default="python")
    parser.add_argument("--device", choices=("cpu", "gpu"), default="cpu")
    for option in PATH_OPTIONS:
        parser.add_argument("--" + option.replace("_", "-"), type=Path)
    if config_args.config:
        try:
            parser.set_defaults(**read_worker_config(config_args.config.absolute()))
        except (OSError, ValueError) as exc:
            parser.error(f"Cannot read worker configuration: {exc}")
    args = parser.parse_args(argv)
    if not args.hub or args.identity is None:
        parser.error("--hub and --identity are required, either as options or in the worker configuration.")
    if args.engine not in ("python", "matlab") or args.device not in ("cpu", "gpu"):
        parser.error("Choose a valid engine (python or matlab) and device (cpu or gpu).")
    if args.device == "gpu" and args.engine != "matlab":
        parser.error("GPU over this API currently requires the native Windows MATLAB engine.")
    return args


def main():
    args = parse_worker_args()
    if args.engine == "matlab" and os.name != "nt":
        parser.error("Launch the MATLAB HTTPS worker from native Windows Python.")
    client = WorkerClient(args.hub, args.ca_file)
    if args.enroll:
        if args.identity.exists():
            parser.error("Choose a new identity file.")
        code = (getpass("Enrollment code: ") if sys.stdin.isatty() else sys.stdin.readline()).strip()
        if not code:
            parser.error("Provide the enrollment code on standard input.")
        try:
            reply = client.post("enroll", {"code": code, "engine": args.engine})
        except HTTPError as exc:
            if exc.code in (401, 409):
                raise SystemExit("The code is invalid, expired or for a different engine. Ask for a new code.") from None
            raise
        with os.fdopen(os.open(args.identity, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
            json.dump({"hub": client.url, **reply}, file)
        print(f"Enrolled {reply['target_key']}")
        return
    identity = json.loads(args.identity.read_text())
    if identity["hub"] != client.url:
        parser.error("The identity belongs to a different Hub URL.")
    if identity.get("engine", "python") != args.engine:
        parser.error("The identity belongs to a different engine.")
    client.token = identity["token"]
    runtime_fields = ("matlab", "matlab_repo") if args.engine == "matlab" else ("python", "weights")
    for field in ("data_root", "workspace", *runtime_fields):
        value = getattr(args, field)
        if value is None:
            parser.error(f"--{field.replace('_', '-')} is required for this worker.")
        if field in {"python", "weights"}:
            if field == "python":
                value.resolve(strict=True)
            setattr(args, field, value.absolute())
        else:
            setattr(args, field, value.resolve(strict=True))
    if not args.active_weights and os.getenv("DETECDIV_WORKER_ACTIVE_WEIGHTS"):
        args.active_weights = Path(os.environ["DETECDIV_WORKER_ACTIVE_WEIGHTS"])
    if args.active_weights:
        args.active_weights = args.active_weights.absolute()
    if args.engine == "matlab":
        if not args.matlab.is_file() or args.matlab.name.lower() != "matlab.exe":
            parser.error("--matlab must point to the Windows matlab.exe.")
        if not (args.matlab_repo / "detecdiv_run_pipeline_job.m").is_file():
            parser.error("--matlab-repo must point to an installed DetecDiv release.")
        release_commit(args.matlab_repo)
    gpu_ready = args.device == "gpu"
    if gpu_ready:
        try:
            verify_matlab_gpu(args.matlab)
        except (OSError, RuntimeError) as exc:
            raise SystemExit(str(exc)) from exc
    if args.engine == "python":
        sync_client = WorkerClient(client.base_url, client.ca_file)
        sync_client.token = client.token
        Thread(target=sync_forever, args=(sync_client, args.identity.parent / "compute-releases", args.python),
               daemon=True).start()
    while True:
        try:
            offer = client.post("claim", {
                "matlab_gpu_ready": gpu_ready, "resources": worker_resources(),
            }).get("job")
        except HTTPError as exc:
            if exc.code in (401, 403):
                raise SystemExit("Worker identity is invalid or revoked.") from exc
        except (URLError, TimeoutError, OSError):
            pass
        else:
            if offer:
                execute_offer(client, args, offer)
        sleep(3)


if __name__ == "__main__":
    main()
