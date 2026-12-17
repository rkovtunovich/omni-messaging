"""Verify content-addressed preview transfers and rehearse delivery without credentials."""

from __future__ import annotations

import argparse
import graphlib
import hashlib
import http.client
import io
import json
import os
import re
import secrets
import stat
import subprocess
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable
from xml.etree import ElementTree as ET

import preview_artifacts as artifacts
import verify

MAX_TRANSFER = 84 * 1024**2
REPOSITORY = "rkovtunovich/omni-messaging"


@dataclass(frozen=True)
class Approval:
    host: str
    transfer: str
    handoff: str


# Only a reviewed change on protected main can supply the release pins.
APPROVED: Approval | None = None
PUBLICATION_ENABLED = False


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def check_digest(value: str) -> None:
    if not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("Expected a lowercase SHA-256 digest.")


def read_transfer(data: bytes, transfer: str, handoff: str) -> dict[str, bytes]:
    check_digest(transfer)
    check_digest(handoff)
    if len(data) > MAX_TRANSFER or sha256(data) != transfer:
        raise ValueError("Transfer digest or size mismatch.")
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if (archive.namelist() != sorted(artifacts.FILES) or archive.comment
                or archive.infolist()[0].header_offset != 0 or data[-22:-18] != b"PK\x05\x06"):
            raise ValueError("Expected exactly the sorted package and symbol pairs.")
        for item in archive.infolist():
            if (item.orig_filename != item.filename or item.flag_bits or item.extra or item.comment
                    or item.compress_type != zipfile.ZIP_STORED or item.compress_size != item.file_size
                    or not 0 < item.file_size <= 4 * 1024**2 or not stat.S_ISREG(item.external_attr >> 16)):
                raise ValueError("Unsafe transfer entry.")
        files = {item.filename: archive.read(item) for item in archive.infolist()}
    return artifacts.verify_archives(files, handoff)


def delivery_order(files: dict[str, bytes]) -> list[str]:
    dependencies = {}
    for product in sorted(artifacts.PRODUCTS):
        with zipfile.ZipFile(io.BytesIO(files[f"{product}.{artifacts.VERSION}.nupkg"])) as package:
            spec = ET.fromstring(package.read(product + ".nuspec"))
        dependencies[product] = sorted({entry.attrib["id"] for entry in spec.findall(".//{*}dependency")
                                        if entry.get("id") in artifacts.PRODUCTS})
    return [f"{product}.{artifacts.VERSION}.{ext}"
            for product in graphlib.TopologicalSorter(dependencies).static_order()
            for ext in ("nupkg", "snupkg")]


def send_pairs(files: dict[str, bytes], put: Callable[[str, bytes, str], int], *, record: bool = False) -> None:
    for name in delivery_order(files):
        symbols = name.endswith(".snupkg")
        resource = "/api/v2/symbolpackage" if symbols else "/api/v2/package"
        boundary = secrets.token_hex(24)
        header = (f'--{boundary}\r\nContent-Disposition: form-data; name="package"; filename="{name}"\r\n'
                  'Content-Type: application/octet-stream\r\n\r\n').encode("ascii")
        body = header + files[name] + f"\r\n--{boundary}--\r\n".encode("ascii")
        try:
            status = put(resource, body, boundary)
        except (OSError, http.client.HTTPException, ValueError):
            raise ValueError(f"Unknown result for {name}. Stop and reconcile before retrying.") from None
        if status not in ((201,) if symbols else (201, 202)):
            raise ValueError(f"HTTP {status} for {name}. Stop and reconcile before retrying.")
        if record:
            print(json.dumps({"archive": name, "sha256": sha256(files[name]), "httpStatus": status}), flush=True)


def simulate(files: dict[str, bytes]) -> None:
    pending = dict(files)

    def accept(resource: str, body: bytes, boundary: str) -> int:
        first, payload = body.split(b"\r\n\r\n", 1)
        name = first.split(b'filename="')[1].split(b'"')[0].decode("ascii")
        if (name not in pending or payload != pending.pop(name) + f"\r\n--{boundary}--\r\n".encode("ascii")
                or (resource == "/api/v2/symbolpackage") != name.endswith(".snupkg")):
            raise ValueError("Simulated delivery differs from the verified archives.")
        return 201

    send_pairs(files, accept)
    if pending:
        raise ValueError("Incomplete simulated delivery.")


def release_approval(commit: str, version: str) -> Approval:
    if APPROVED is None:
        raise ValueError("Publication disabled. No reviewed transfer is configured.")
    required = {
        "GITHUB_REPOSITORY": REPOSITORY, "GITHUB_REPOSITORY_ID": "1498942930",
        "GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REF": "refs/heads/main",
        "GITHUB_REF_PROTECTED": "true", "GITHUB_RUN_ATTEMPT": "1",
        "GITHUB_WORKFLOW_REF": REPOSITORY + "/.github/workflows/publish-preview.yml@refs/heads/main",
    }
    if (any(os.environ.get(k) != v for k, v in required.items())
            or (commit, version) != (artifacts.COMMIT, artifacts.VERSION)
            or not re.fullmatch(r"[a-z0-9][a-z0-9.-]*\.[a-z]{2,}", APPROVED.host)):
        raise ValueError("Unapproved source, workflow, run or staging host.")
    check_digest(APPROVED.transfer)
    check_digest(APPROVED.handoff)
    if verify.git("rev-parse", "HEAD").decode().strip() != os.environ.get("GITHUB_SHA"):
        raise ValueError("Workflow checkout mismatch.")
    verify.git("merge-base", "--is-ancestor", commit, "HEAD")
    if any(verify.managed_tree(ref) != verify.MANAGED_TREE for ref in (commit, "HEAD")):
        raise ValueError("Reviewed source mismatch.")
    return APPROVED


def fetch(approval: Approval) -> bytes:
    connection = http.client.HTTPSConnection(approval.host, timeout=30)
    try:
        connection.request("GET", f"/{approval.transfer}.zip")
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError("Transfer unavailable. Redirects are prohibited.")
        return response.read(MAX_TRANSFER + 1)
    finally:
        connection.close()


def publish(files: dict[str, bytes], key: str) -> None:
    if not PUBLICATION_ENABLED or APPROVED is None or artifacts.inventory_digest(files) != APPROVED.handoff:
        raise ValueError("No approved handoff.")
    if not key:
        raise ValueError("Missing short-lived NuGet authorization.")

    def put(resource: str, body: bytes, boundary: str) -> int:
        connection = http.client.HTTPSConnection("www.nuget.org", timeout=45)
        try:
            connection.request("PUT", resource, body, {
                "Content-Type": f"multipart/form-data; boundary={boundary}",
                "X-NuGet-ApiKey": key,
            })
            return connection.getresponse().status
        finally:
            connection.close()

    send_pairs(files, put, record=True)


def main() -> None:
    key = os.environ.pop("NUGET_API_KEY", "")
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="mode", required=True)
    local = commands.add_parser("rehearse", allow_abbrev=False)
    local.add_argument("--transfer", type=Path, required=True)
    local.add_argument("--sha256", required=True)
    local.add_argument("--handoff-sha256", required=True)
    for mode in ("check", "stage", "publish"):
        command = commands.add_parser(mode, allow_abbrev=False)
        command.add_argument("--commit", required=True)
        command.add_argument("--version", required=True)
    args = parser.parse_args()
    if args.mode in ("stage", "publish") and not PUBLICATION_ENABLED:
        raise ValueError("Publication disabled.")
    if args.mode == "rehearse":
        path = args.transfer.absolute()
        transfer, handoff = args.sha256, args.handoff_sha256
    else:
        approval = release_approval(args.commit, args.version)
        transfer, handoff = approval.transfer, approval.handoff
        path = Path(os.environ["RUNNER_TEMP"]) / (transfer + ".zip")
    if args.mode in ("stage", "check"):
        data = fetch(approval)
    else:
        info = path.lstat()
        if (path.resolve() != path or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_size > MAX_TRANSFER):
            raise ValueError("Use an ordinary, bounded transfer file.")
        data = path.read_bytes()
    files = read_transfer(data, transfer, handoff)
    if args.mode == "publish":
        publish(files, key)
    else:
        simulate(files)
        if args.mode == "stage":
            with path.open("xb") as stream:
                stream.write(data)
    print(json.dumps({
        "operation": args.mode, "archives": len(files), "commit": artifacts.COMMIT, "version": artifacts.VERSION,
        "transferSha256": transfer, "handoffSha256": handoff, "publicationAllowed": args.mode == "publish",
    }))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.SubprocessError, http.client.HTTPException,
            zipfile.BadZipFile, ET.ParseError) as error:
        raise SystemExit(str(error)) from error
