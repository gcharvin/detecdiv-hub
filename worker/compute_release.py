"""Format and filesystem checks for immutable Python compute releases."""

import hashlib
import json
from pathlib import PurePosixPath
import re
import stat
from zipfile import ZipFile


MAX_PACKAGE_BYTES = 5 * 1024**3
PROFILE = "python-cpu"
TOOLS = {"cellposesam", "mask_geometry", "hoctmodel"}
ENTRYPOINT = "python/detecdiv_explorer/hub_pipeline_worker.py"
WEIGHTS = "models/cpsam_v2"
HOCT_MANIFEST = "hoct/release.json"


def valid_release_id(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def file_digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def describe_archive(archive: ZipFile):
    members = archive.infolist()
    names = {member.filename for member in members}
    if len(members) != len(names) or len(members) > 25000:
        raise ValueError("The package has duplicate or excessive entries.")
    if sum(member.file_size for member in members) > MAX_PACKAGE_BYTES:
        raise ValueError("The unpacked package exceeds 5 GiB.")
    for member in members:
        name = member.filename
        path = PurePosixPath(name)
        if (not path.parts or path.is_absolute() or ".." in path.parts or "\\" in name
                or ":" in name or name.rstrip("/") != path.as_posix()
                or stat.S_ISLNK(member.external_attr >> 16)):
            raise ValueError("The package contains an invalid path.")
    if "release.json" not in names or archive.getinfo("release.json").file_size > 8192:
        raise ValueError("The package needs a release.json manifest.")
    manifest = json.loads(archive.read("release.json"))
    if not isinstance(manifest, dict):
        raise ValueError("Invalid release manifest.")
    label, tools = manifest.get("name"), manifest.get("tools")
    if (manifest.get("schema_version") != 1 or manifest.get("profile") != PROFILE
            or not isinstance(label, str) or not label.strip() or len(label) > 120
            or not isinstance(tools, dict) or not tools or not tools.keys() <= TOOLS
            or any(not isinstance(version, str) or not version.strip() or len(version) > 120
                   for version in tools.values())):
        raise ValueError("Invalid release name, profile, or tool versions.")
    required = {ENTRYPOINT}
    if "cellposesam" in tools:
        required.add(WEIGHTS)
    if "hoctmodel" in tools:
        required.update({HOCT_MANIFEST, "hoct/run_hoct.py"})
    if not required <= names or any(archive.getinfo(name).file_size == 0 for name in required):
        raise ValueError("The package is missing its engine or required model files.")
    versions = manifest.get("base_packages")
    if not isinstance(versions, dict) or not versions or any(
        re.fullmatch(r"[a-z0-9_-]+", key) is None or not isinstance(value, str) or not value
        for key, value in versions.items()
    ):
        raise ValueError("Declare the versions required in the base Python environment.")
    return {"name": label, "profile": PROFILE, "tools": tools, "base_packages": versions}
