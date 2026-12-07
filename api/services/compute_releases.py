"""Published and staged releases for the Hub's Python HTTPS workers."""

from datetime import datetime, timedelta, timezone
import os
from zipfile import ZipFile

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from api.models import ApiWorker, ExecutionTarget, Job, SystemSetting
from worker.compute_release import describe_archive, valid_release_id


KEY = "python_compute_release"
PREFIX = KEY + ":"


def release_state(db):
    setting = db.get(SystemSetting, KEY)
    return setting.value_json if setting else {}


def release_record(db, sha):
    if not valid_release_id(sha):
        return None
    setting = db.get(SystemSetting, PREFIX + sha)
    return setting.value_json if setting else None


def save_setting(db, key, value):
    statement = insert(SystemSetting).values(key=key, value_json=value)
    db.execute(statement.on_conflict_do_update(index_elements=["key"], set_={"value_json": value}))


def releases_dir(root):
    path = root / "compute-releases"
    if path.resolve() != path:
        raise ValueError("Invalid compute release store.")
    return path


def register_archive(db, root, source, sha, size):
    if not valid_release_id(sha):
        raise ValueError("Invalid package SHA-256.")
    with ZipFile(source) as archive:
        manifest = describe_archive(archive)
    directory = releases_dir(root)
    directory.mkdir(exist_ok=True)
    destination = directory / (sha + ".zip")
    try:
        os.link(source, destination)
    except FileExistsError:
        if destination.resolve() != destination or not destination.is_file() or destination.stat().st_size != size:
            raise ValueError("The stored release archive is invalid.") from None
    release = {"sha256": sha, "size_bytes": size, **manifest}
    save_setting(db, PREFIX + sha, release)
    db.commit()
    return release


def target_has_release(target, sha):
    metadata = target.metadata_json or {}
    return sha in (metadata.get("compute_releases_ready") or [])


def release_workers(db):
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=40)
    statement = select(ExecutionTarget, ApiWorker).join(ApiWorker, ApiWorker.target_id == ExecutionTarget.id).where(
        ApiWorker.token_hash.is_not(None), ExecutionTarget.metadata_json["worker_engine"].as_string() == "python",
    ).order_by(ExecutionTarget.target_key)
    return [
        {
            "target": target.target_key,
            "online": worker.last_seen_at is not None and worker.last_seen_at >= cutoff,
            "ready": (target.metadata_json or {}).get("compute_releases_ready", []),
            "error": (target.metadata_json or {}).get("compute_release_error"),
        }
        for target, worker in db.execute(statement)
    ]


def catalog(db):
    return {
        **release_state(db),
        "releases": list(db.scalars(
            select(SystemSetting.value_json).where(SystemSetting.key.like(PREFIX + "%")).order_by(
                SystemSetting.created_at.desc()
            )
        )),
        "workers": release_workers(db),
    }


def configure_release(db, sha, *, publish):
    """Keep preparation separate from publication and serialize changes to the default."""
    statement = insert(SystemSetting).values(key=KEY, value_json={}).on_conflict_do_nothing()
    db.execute(statement)
    setting = db.get(SystemSetting, KEY, with_for_update=True, populate_existing=True)
    state = dict(setting.value_json)
    if publish:
        if not any(worker["online"] and sha in worker["ready"] for worker in release_workers(db)):
            raise ValueError("Prepare this release on an online worker before publishing.")
        state["active"] = sha
        if state.get("staged") == sha:
            state.pop("staged")
    else:
        state["staged"] = sha
    setting.value_json = state
    db.commit()
    return state


def desired_releases(db, target):
    if (target.metadata_json or {}).get("worker_engine") != "python":
        return []
    field = Job.params_json["execution"]["compute_release"].as_string()
    pinned = db.scalars(select(field).where(
        Job.execution_target_id == target.id, Job.status.in_(("queued", "running", "cancelling")),
        field.is_not(None),
    ).distinct())
    state = release_state(db)
    hashes = list(dict.fromkeys((state.get("active"), state.get("staged"), *pinned)))
    return [release for sha in hashes if (release := release_record(db, sha))]
