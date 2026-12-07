"""Administrator-managed weights for the bundled CellposeSAM adapter."""

import hashlib
import os
from pathlib import Path
import tempfile
from uuid import uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from api.config import get_settings
from api.models import User
from api.services.users import get_current_identity

router = APIRouter(prefix="/admin/models", tags=["models"])
WEIGHTS = "cpsam_v2"
ACTIVE = "cellposesam-active"
MAX_BYTES = 4 * 1024**3


def require_model_admin(identity: tuple[User, str] = Depends(get_current_identity)) -> None:
    user, mode = identity
    if mode != "session":
        raise HTTPException(401, "Sign in to manage models.")
    if user.role != "admin":
        raise HTTPException(403, "Administrator access required.")


def store_root() -> Path | None:
    root = get_settings().python_model_store_root
    return Path(root).resolve() if root else None


def require_store() -> Path:
    root = store_root()
    if root is None or not root.is_dir():
        raise HTTPException(503, "Configure the model directory on the Hub.")
    return root


def version_id(name):
    return len(name) == 64 and all(char in "0123456789abcdef" for char in name)


def catalog(root):
    active = root / ACTIVE
    try:
        active_stat = active.stat()
    except FileNotFoundError:
        active_stat = None
    versions = root / "cellposesam"
    rows = []
    active_id = None
    if versions.is_dir():
        for path in sorted(versions.iterdir()):
            weights = path / WEIGHTS
            if version_id(path.name) and not path.is_symlink() and weights.is_file() and not weights.is_symlink():
                weights_stat = weights.stat()
                selected = active_stat is not None and os.path.samestat(active_stat, weights_stat)
                rows.append({"sha256": path.name, "size_bytes": weights_stat.st_size, "active": selected})
                if selected:
                    active_id = path.name
    return {
        "enabled": True,
        "active": active_id or ("legacy" if (root / WEIGHTS).is_file() else None),
        "versions": rows,
        "max_upload_bytes": MAX_BYTES,
    }


@router.get("/cellposesam", dependencies=[Depends(require_model_admin)])
def list_models():
    root = store_root()
    return catalog(root) if root is not None and root.is_dir() else {"enabled": False}


@router.post("/cellposesam", status_code=201, dependencies=[Depends(require_model_admin)])
async def import_model(request: Request, content_length: int | None = Header(default=None)):
    root = require_store()
    if request.headers.get("content-type") != "application/octet-stream":
        raise HTTPException(415, "Send the weights file as application/octet-stream.")
    if content_length is not None and content_length > MAX_BYTES:
        raise HTTPException(413, "The weights file exceeds the 4 GiB limit.")

    checksum = hashlib.sha256()
    size = 0
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=root, prefix=".weights-", delete=False) as file:
            temporary = Path(file.name)
            async for chunk in request.stream():
                size += len(chunk)
                if size > MAX_BYTES:
                    raise HTTPException(413, "The weights file exceeds the 4 GiB limit.")
                checksum.update(chunk)
                await run_in_threadpool(file.write, chunk)
        if not size:
            raise HTTPException(422, "Choose a nonempty weights file.")
        version = checksum.hexdigest()
        directory = root / "cellposesam" / version
        if directory.resolve() != directory:
            raise HTTPException(409, "Invalid model storage directory.")
        directory.mkdir(parents=True, exist_ok=True)
        try:
            os.link(temporary, directory / WEIGHTS)
        except FileExistsError:
            if not (directory / WEIGHTS).is_file() or (directory / WEIGHTS).is_symlink():
                raise HTTPException(409, "Invalid stored model file.")
    except OSError as exc:
        raise HTTPException(503, "The Hub could not write the model file. Check storage and permissions.") from exc
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return {"sha256": version, "size_bytes": size}


@router.put("/cellposesam/active/{version}", dependencies=[Depends(require_model_admin)])
def activate_model(version: str):
    root = require_store()
    if not version_id(version):
        raise HTTPException(404, "Unknown CellposeSAM version.")
    relative = Path("cellposesam") / version / WEIGHTS
    candidate = root / relative
    if candidate.resolve() != candidate or not candidate.is_file():
        raise HTTPException(404, "Unknown CellposeSAM version.")
    temporary = root / (".active-" + uuid4().hex)
    try:
        # A hard link is also visible to workers that access the Samba host's
        # backing directory directly. Keep replacement atomic during activation.
        os.link(candidate, temporary)
        os.replace(temporary, root / ACTIVE)
    except OSError as exc:
        raise HTTPException(503, "Could not activate the model. Check the model directory.") from exc
    finally:
        temporary.unlink(missing_ok=True)
    return {"active": version}
