"""Administrator controls for Python compute releases."""

import hashlib
from pathlib import Path
from tempfile import NamedTemporaryFile
from zipfile import BadZipFile

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from api.db import SessionLocal, get_db
from api.routes_models import require_model_admin, require_store
from api.services.compute_releases import catalog, configure_release, register_archive, release_record
from worker.compute_release import MAX_PACKAGE_BYTES


router = APIRouter(prefix="/admin/compute-releases", tags=["compute-releases"],
                   dependencies=[Depends(require_model_admin)])


@router.get("")
def list_compute_releases(db: Session = Depends(get_db)):
    require_store()
    return catalog(db)


def register(root, path, sha, size):
    with SessionLocal() as db:
        return register_archive(db, root, path, sha, size)


@router.post("", status_code=201)
async def upload_compute_release(request: Request, content_length: int | None = Header(default=None)):
    root = require_store()
    if request.headers.get("content-type") != "application/octet-stream":
        raise HTTPException(415, "Send the ZIP package as application/octet-stream.")
    if content_length is not None and content_length > MAX_PACKAGE_BYTES:
        raise HTTPException(413, "The release exceeds 5 GiB.")
    checksum = hashlib.sha256()
    size = 0
    path = None
    try:
        with NamedTemporaryFile(dir=root, prefix=".compute-release-", delete=False) as file:
            path = Path(file.name)
            async for chunk in request.stream():
                size += len(chunk)
                if size > MAX_PACKAGE_BYTES:
                    raise HTTPException(413, "The release exceeds 5 GiB.")
                await run_in_threadpool(file.write, chunk)
                checksum.update(chunk)
        return await run_in_threadpool(register, root, path, checksum.hexdigest(), size)
    except (ValueError, BadZipFile) as error:
        raise HTTPException(422, str(error)) from error
    except OSError as error:
        raise HTTPException(503, "Could not store the compute release.") from error
    finally:
        if path is not None:
            path.unlink(missing_ok=True)


@router.put("/{sha}/prepare")
def prepare_release(sha: str, db: Session = Depends(get_db)):
    if release_record(db, sha) is None:
        raise HTTPException(404, "Compute release not found.")
    return configure_release(db, sha, publish=False)


@router.put("/{sha}/publish")
def publish_release(sha: str, db: Session = Depends(get_db)):
    if release_record(db, sha) is None:
        raise HTTPException(404, "Compute release not found.")
    try:
        return configure_release(db, sha, publish=True)
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
