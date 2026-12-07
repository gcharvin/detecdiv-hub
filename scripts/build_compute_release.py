"""Build a versioned Python CPU release from a Detective commit and model assets."""

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import shutil
import subprocess
from tarfile import open as open_tar
from tempfile import TemporaryDirectory
from zipfile import ZipFile


def build(options, output, scratch):
    source = options.detective_source.resolve(strict=True)
    if not options.weights and not options.hoct:
        raise ValueError("Provide CellposeSAM weights, a HOCT release, or both.")
    revision = subprocess.check_output(
        ["git", "-C", str(source), "rev-parse", options.commit + "^{commit}"], text=True
    ).strip()
    source_tar = scratch / "source.tar"
    subprocess.run(
        ["git", "-C", str(source), "archive", "-o", str(source_tar), revision, "detecdiv_explorer"], check=True
    )
    tools = {"mask_geometry": revision[:12]}
    dependencies = dict(entry.split("=", 1) for entry in options.base_package)
    with ZipFile(output, "w") as archive, open_tar(source_tar) as snapshot:
        for member in snapshot:
            if member.isfile():
                with snapshot.extractfile(member) as stream, archive.open("python/" + member.name, "w") as target:
                    shutil.copyfileobj(stream, target)
        if options.weights:
            archive.write(options.weights, "models/cpsam_v2")
            tools["cellposesam"] = dependencies["cellpose"]
        if options.hoct:
            manifest_path = options.hoct.resolve(strict=True)
            root = manifest_path.parent
            manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
            if manifest.get("format") != "hoct_model.release.v1" or manifest.get("immutable") is not True:
                raise ValueError("Choose the manifest of a published HOCT release.")
            archive.write(manifest_path, "hoct/release.json")
            for entry in manifest["generated_files"]:
                relative = PurePosixPath(entry["path"])
                path = (root / relative).resolve(strict=True)
                if relative.is_absolute() or ".." in relative.parts or not path.is_relative_to(root):
                    raise ValueError("The HOCT manifest contains an invalid path.")
                with path.open("rb") as stream:
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                if path.stat().st_size != entry["bytes"] or digest != entry["sha256"]:
                    raise ValueError(f"HOCT release checksum differs: {relative}")
                archive.write(path, "hoct/" + relative.as_posix())
            tools["hoctmodel"] = manifest["release_id"]
        archive.writestr("release.json", json.dumps({
            "schema_version": 1, "name": options.name, "profile": "python-cpu",
            "detective_commit": revision, "tools": tools, "base_packages": dependencies,
        }, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--detective-source", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--weights", type=Path)
    parser.add_argument("--hoct", type=Path, help="Path to the published HOCT release.json")
    parser.add_argument("--base-package", action="append", required=True, metavar="NAME=VERSION")
    parser.add_argument("output", type=Path)
    options = parser.parse_args()
    output = options.output.resolve()
    if output.exists():
        parser.error("Choose a new output archive.")
    try:
        with TemporaryDirectory(prefix=".compute-release-", dir=output.parent) as temp:
            scratch = Path(temp)
            archive = scratch / "release.zip"
            build(options, archive, scratch)
            archive.rename(output)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    with output.open("rb") as stream:
        print(hashlib.file_digest(stream, "sha256").hexdigest(), output)


if __name__ == "__main__":
    main()
