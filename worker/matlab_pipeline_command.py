"""Shared MATLAB entry point for DetecDiv pipeline workers."""

from pathlib import Path


def build_pipeline_matlab_entrypoint(payload_path: Path, *, matlab_max_threads: int | None,
                                    work_dir: Path | None = None) -> str:
    run_command = f"detecdiv_run_pipeline_job('{matlab_escape(str(payload_path))}')"
    run_command = "setenv('DETECDIV_ROOT', pwd); " + run_command
    if work_dir is not None:
        run_command = "setenv('DETECDIV_ROOT', pwd); detecdiv_setup_path(pwd, 'DetecDivRoot', pwd); " + \
            f"cd('{matlab_escape(str(work_dir))}'); detecdiv_run_pipeline_job('{matlab_escape(str(payload_path))}')"
    if matlab_max_threads is None:
        return run_command
    return f"maxNumCompThreads({matlab_max_threads}); {run_command}"


def matlab_escape(path: str) -> str:
    return path.replace("\\", "/").replace("'", "''")
