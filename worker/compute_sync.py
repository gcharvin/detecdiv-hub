"""Prepare Hub-published compute releases locally while jobs keep running."""

import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request
from zipfile import BadZipFile, ZipFile

from worker.compute_release import describe_archive, file_digest, valid_release_id


START_MODULE = (
    "import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); "
    "runpy.run_module('detecdiv_explorer.hub_pipeline_worker',run_name='__main__',alter_sys=True)"
)
PROBE = """
import importlib.metadata as metadata
import json
from pathlib import Path
import sys
root = Path(sys.argv[1])
manifest = json.loads((root / 'release.json').read_text())
for name, version in manifest['base_packages'].items():
    if metadata.version(name) != version:
        raise ValueError(f'{name} requires {version}, found {metadata.version(name)}')
sys.path.insert(0, str(root / 'python'))
from detecdiv_explorer import hub_pipeline_worker
if 'cellposesam' in manifest['tools']:
    from cellpose import models
if 'hoctmodel' in manifest['tools']:
    import skimage
    from detecdiv_explorer.hoct_workflow import _release
    _release(root / 'hoct' / 'release.json')
"""


def release_directory(cache, sha):
    if not valid_release_id(sha):
        raise ValueError("Invalid compute release ID.")
    folder = cache / sha
    if folder.resolve() != folder or not (folder / ".ready").is_file():
        raise ValueError("The pinned compute release is unavailable on this worker.")
    return folder


def download_archive(client, record, partial):
    sha, size = record["sha256"], record["size_bytes"]
    offset = partial.stat().st_size if partial.exists() else 0
    if offset == size:
        return
    headers = {"Authorization": "Bearer " + client.token}
    if 0 < offset < size:
        headers["Range"] = f"bytes={offset}-"
    else:
        offset = 0
    request = Request(client.url + f"compute-releases/{sha}", headers=headers)
    with client.opener.open(request, timeout=30) as response:
        if response.status == 206:
            if response.headers.get("Content-Range") != f"bytes {offset}-{size - 1}/{size}":
                raise ValueError("Unexpected byte range for the release archive.")
        elif response.status == 200:
            offset = 0
        else:
            raise ValueError("The Hub returned an unexpected download response.")
        with partial.open("ab" if offset else "wb") as stream:
            while block := response.read(1024 * 1024):
                offset += len(block)
                if offset > size:
                    raise ValueError("The release exceeded the length announced by the Hub.")
                stream.write(block)


def prepare_release(client, cache, interpreter, record):
    sha = record["sha256"]
    if not valid_release_id(sha):
        raise ValueError("Invalid compute release ID.")
    partial = cache / f".{sha}.zip.part"
    download_archive(client, record, partial)
    if partial.stat().st_size != record["size_bytes"]:
        raise ValueError("The release download is incomplete.")
    if file_digest(partial) != sha:
        partial.unlink()
        raise ValueError("Release SHA-256 verification failed.")
    with TemporaryDirectory(prefix=".prepare-", dir=cache) as temporary:
        staging = Path(temporary) / "release"
        with ZipFile(partial) as archive:
            describe_archive(archive)
            archive.extractall(staging)
        env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "CUDA_VISIBLE_DEVICES": ""}
        probe = subprocess.run(
            [str(interpreter), "-I", "-B", "-c", PROBE, str(staging)],
            capture_output=True, text=True, timeout=70, env=env,
        )
        if probe.returncode:
            raise ValueError(probe.stderr.strip().splitlines()[-1] if probe.stderr.strip() else "Release probe failed.")
        (staging / ".ready").touch()
        staging.rename(cache / sha)
    partial.unlink()


def sync_forever(client, cache, interpreter):
    cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    error, delay = None, 3
    while True:
        try:
            ready = [folder.name for folder in cache.iterdir()
                     if valid_release_id(folder.name) and not folder.is_symlink() and (folder / ".ready").is_file()]
            response = client.post("compute-releases", {"ready": ready[:256], "error": error})
            wanted = [item for item in response["releases"] if item["sha256"] not in ready]
            if wanted:
                # Prepare one release at a time and report it before starting the next transfer.
                prepare_release(client, cache, interpreter, wanted[0])
            error, delay = None, 3
        except HTTPError as exc:
            if exc.code in (401, 403):
                return
            error, delay = f"Hub returned HTTP {exc.code} while preparing a release.", 20
        except (URLError, OSError, ValueError, BadZipFile, KeyError, subprocess.SubprocessError) as exc:
            error, delay = str(exc)[-600:], 20
        sleep(delay)
