"""Import and prepare a release on a Hub, optionally publishing after worker validation."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import ssl
import subprocess
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


CONTAINER_ADMIN = """
import hashlib
import json
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile

from api.db import SessionLocal
from api.routes_models import require_store
from api.services.compute_releases import catalog, configure_release, register_archive, release_record
from worker.compute_release import MAX_PACKAGE_BYTES

action, sha = sys.argv[1:3]
root = require_store()
with SessionLocal() as db:
    if action == "catalog":
        result = catalog(db)
    elif action == "import":
        total = 0
        checksum = hashlib.sha256()
        temporary = None
        try:
            with NamedTemporaryFile(dir=root, prefix=".compute-release-", delete=False) as file:
                temporary = Path(file.name)
                while block := sys.stdin.buffer.read(1024 * 1024):
                    total += len(block)
                    if total > MAX_PACKAGE_BYTES:
                        raise ValueError("The release exceeds 5 GiB.")
                    file.write(block)
                    checksum.update(block)
            if checksum.hexdigest() != sha:
                raise ValueError("The release archive differs from the local checksum.")
            result = register_archive(db, root, temporary, sha, total)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
    else:
        if action not in ("prepare", "publish") or release_record(db, sha) is None:
            raise ValueError("Unknown action or compute release.")
        result = configure_release(db, sha, publish=action == "publish")
print(json.dumps(result))
"""


def local_container_request(container, sha, package):
    service = subprocess.check_output(
        ["docker", "inspect", "--format", '{{index .Config.Labels "com.docker.compose.service"}}', container],
        text=True,
    ).strip()
    if service != "api":
        raise ValueError("Choose the API container of the intended DetecDiv Compose installation.")

    def request(method="GET", suffix="", body=None, headers=None):
        action = {"GET": "catalog", "POST": "import"}.get(method) or suffix.rsplit("/", 1)[-1]
        command = ["docker", "exec", "-i", container, "python", "-c", CONTAINER_ADMIN, action, sha]
        if action == "import":
            with package.open("rb") as stream:
                output = subprocess.check_output(command, stdin=stream, text=True)
        else:
            output = subprocess.check_output(command, stdin=subprocess.DEVNULL, text=True)
        return json.loads(output)

    return request


def https_request(hub, ca_file, token):
    url = urlsplit(hub)
    if (url.scheme != "https" or not url.hostname or url.username or url.password
            or url.path.rstrip("/") or url.query or url.fragment):
        raise ValueError("Use an HTTPS Hub address.")
    context = ssl.create_default_context(cafile=ca_file)
    opener = build_opener(NoRedirect(), HTTPSHandler(context=context))
    base = hub.rstrip("/") + "/admin/compute-releases"

    def request(method="GET", suffix="", body=None, headers=None):
        req = Request(base + suffix, data=body, method=method, headers={
            "Authorization": "Bearer " + token, **(headers or {}),
        })
        with opener.open(req, timeout=60) as response:
            return json.load(response)

    return request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("hub", nargs="?", help="HTTPS address of the Hub")
    parser.add_argument("package", type=Path)
    parser.add_argument("--ca-file")
    parser.add_argument("--local-container", help="Operate on a local Docker Compose API container as its administrator")
    parser.add_argument("--publish", action="store_true", help="Publish after a worker reports readiness")
    parser.add_argument("--timeout", type=int, default=600, help="Seconds to wait for worker preparation")
    args = parser.parse_args()
    if bool(args.hub) == bool(args.local_container):
        parser.error("Select the Hub with its HTTPS address or --local-container.")
    if args.hub and not (token := os.environ.get("DETECDIV_HUB_ADMIN_TOKEN")):
        parser.error("Set DETECDIV_HUB_ADMIN_TOKEN to a Hub administrator session token.")

    try:
        with args.package.open("rb") as stream:
            sha = hashlib.file_digest(stream, "sha256").hexdigest()
        request = (local_container_request(args.local_container, sha, args.package) if args.local_container
                   else https_request(args.hub, args.ca_file, token))
        status = request()
        release = next((row for row in status["releases"] if row["sha256"] == sha), None)
        if release is None:
            with args.package.open("rb") as stream:
                blocks = iter(lambda: stream.read(1024 * 1024), b"")
                release = request("POST", body=blocks, headers={
                    "Content-Type": "application/octet-stream", "Content-Length": str(args.package.stat().st_size),
                })
            if release["sha256"] != sha:
                raise ValueError("The Hub registered a different archive checksum.")
        if status.get("active") == sha:
            ready = [worker["target"] for worker in status["workers"] if worker["online"] and sha in worker["ready"]]
            print(f"Already published: {release['name']} ({sha})")
            print("Online and ready: " + (", ".join(ready) or "none"))
            return
        if status.get("staged") != sha:
            request("PUT", f"/{sha}/prepare")
        print(f"Preparing {release['name']} ({sha})", flush=True)
        if args.publish:
            deadline = monotonic() + args.timeout
            while monotonic() < deadline:
                status = request()
                ready = [worker["target"] for worker in status["workers"] if worker["online"] and sha in worker["ready"]]
                if ready:
                    request("PUT", f"/{sha}/publish")
                    print(f"Published {sha} · Online and ready: {', '.join(ready)}")
                    break
                sleep(5)
            else:
                parser.exit(1, "The release is staged. No online worker reported readiness before the deadline.\n")
    except HTTPError as error:
        parser.exit(1, f"Hub request failed ({error.code}): {error.read(4096).decode(errors='replace')}\n")
    except (OSError, ValueError, URLError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Compute release deployment failed: {error}\n")


if __name__ == "__main__":
    main()
