"""Check an exact, digest-bound set of unsigned preview archives without extracting or executing them."""

from __future__ import annotations

import hashlib
import io
import json
import re
import stat
import uuid
import zipfile
from pathlib import Path
from xml.etree import ElementTree as ET

import verify

COMMIT = "10f8d5920f17cb22afbdcd6e217e22eee2833e3f"
VERSION = "0.1.0-preview.1"
REPOSITORY = "https://github.com/rkovtunovich/omni-messaging"
PRODUCTS = (
    "OmniResourceSuite.Core.Identifiers",
    "OmniResourceSuite.Messaging.Abstractions",
    verify.TOOL,
    "OmniResourceSuite.Messaging.Idempotency.EFCore",
    "OmniResourceSuite.Messaging.Outbox.EFCore",
    "OmniResourceSuite.Messaging.Runtime",
    "OmniResourceSuite.Messaging.Serialization",
    "OmniResourceSuite.Messaging.Testing",
    "OmniResourceSuite.Messaging.Transport.Abstractions",
    "OmniResourceSuite.Messaging.Transport.Kafka",
)
FILES = {f"{name}.{VERSION}.{ext}" for name in PRODUCTS for ext in ("nupkg", "snupkg")}
SOURCE_LINK = json.dumps({"documents": {
    "/_/*": f"https://raw.githubusercontent.com/rkovtunovich/omni-messaging/{COMMIT}/*",
}}, separators=(",", ":")).encode()
SOURCE_LINK_GUID = uuid.UUID("cc110556-a091-4d38-9fec-25ab9a351a6a").bytes_le
TOOL_FILES = {
    "DotnetToolSettings.xml", f"{verify.TOOL}.deps.json", f"{verify.TOOL}.runtimeconfig.json",
    f"{verify.TOOL}.pdb", "Fluid.dll", "Microsoft.Extensions.FileProviders.Abstractions.dll",
    "Microsoft.Extensions.Primitives.dll", "NJsonSchema.Annotations.dll", "NJsonSchema.CodeGeneration.CSharp.dll",
    "NJsonSchema.CodeGeneration.dll", "NJsonSchema.dll", "Namotion.Reflection.dll", "Newtonsoft.Json.dll",
    "Parlot.dll", "TimeZoneConverter.dll", "YamlDotNet.dll",
}


def inventory_digest(archives: dict[str, bytes]) -> str:
    inventory = {
        "schemaVersion": 1, "repository": REPOSITORY, "commit": COMMIT, "version": VERSION,
        "publicationAllowed": False,
        "archiveSha256": {name: hashlib.sha256(data).hexdigest() for name, data in archives.items()},
    }
    encoded = json.dumps(inventory, indent=2, sort_keys=True) + "\n"
    return hashlib.sha256(encoded.encode()).hexdigest()


def read_archives(directory: Path) -> dict[str, bytes]:
    for part in (directory, *directory.parents):
        info = part.lstat()
        if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise ValueError("Use a directory without redirects.")
    if {p.name for p in directory.iterdir()} != FILES:
        raise ValueError("Expected exactly the ten reviewed package and symbol pairs.")
    archives = {}
    for name in sorted(FILES):
        path = directory / name
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 4 * 1024**2
                or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            raise ValueError(f"Expected an ordinary, bounded file for {name}.")
        archives[name] = path.read_bytes()
    return archives


def contents(data: bytes, name: str, symbols: bool, folder: str) -> dict[str, bytes]:
    expected = {"[Content_Types].xml", "_rels/.rels", f"{name}.nuspec"}
    if symbols:
        expected.add(f"{folder}/{name}.pdb")
    else:
        expected.update({"LICENSE", "README.md", f"{folder}/{name}.dll", f"{folder}/{name}.xml"})
        if name == verify.TOOL:
            expected.add("THIRD-PARTY-NOTICES")
            expected.update(f"{folder}/{file}" for file in TOOL_FILES)
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        entries = archive.infolist()
        if (len(entries) != len(expected) + 1 or sum(e.file_size for e in entries) > 16 * 1024**2
                or any(e.orig_filename != e.filename or stat.S_IFMT(e.external_attr >> 16) not in (0, stat.S_IFREG)
                       for e in entries)):
            raise ValueError(f"Invalid ZIP entries for {name}.")
        # NuGet SDKs can emit a generated part name for the package properties.
        properties = "package/services/metadata/core-properties/"
        remaining = set(archive.namelist()) - expected
        if (not expected.issubset(archive.namelist()) or len(remaining) != 1
                or not re.fullmatch(properties + r"(nuget|[0-9a-f]{32})\.psmdcp", remaining.pop())):
            raise ValueError(f"Unexpected ZIP inventory for {name}.")
        return {e.filename: archive.read(e) for e in entries}


def check_metadata(data: bytes, name: str, symbols: bool) -> None:
    root = ET.fromstring(data)
    if len(root) != 1 or root.find("{*}metadata") is None:
        raise ValueError(f"Missing package metadata for {name}.")
    meta = root[0]
    fields = {"id": name, "version": VERSION, "projectUrl": REPOSITORY}
    if not symbols:
        fields.update(authors="OmniResourceSuite", readme="README.md", license="LICENSE")
    for field, value in fields.items():
        if [entry.text for entry in meta.findall("{*}" + field)] != [value]:
            raise ValueError(f"Invalid {field} for {name}.")
    repository = {"type": "git", "url": REPOSITORY, "commit": COMMIT}
    if [entry.attrib for entry in meta.findall("{*}repository")] != [repository]:
        raise ValueError(f"Incorrect source for {name}.")
    types = [entry.get("name") for entry in meta.findall("{*}packageTypes/{*}packageType")]
    expected_types = ["SymbolsPackage"] if symbols else ["DotnetTool"] if name == verify.TOOL else []
    if types != expected_types:
        raise ValueError(f"Incorrect package type for {name}.")
    for dep in meta.findall(".//{*}dependency"):
        product = dep.get("id", "")
        if product.lower().startswith("omniresourcesuite.") and (product not in PRODUCTS or dep.get("version") != VERSION):
            raise ValueError(f"Unexpected product dependency for {name}.")


def check_pair(name: str, package: bytes, symbols: bytes) -> None:
    folder = "tools/net10.0/any" if name == verify.TOOL else "lib/net10.0"
    product = contents(package, name, False, folder)
    debug = contents(symbols, name, True, folder)
    check_metadata(product[f"{name}.nuspec"], name, False)
    check_metadata(debug[f"{name}.nuspec"], name, True)
    if product["LICENSE"] != (verify.ROOT / "LICENSE").read_bytes() or not product["README.md"].strip():
        raise ValueError(f"Invalid license or readme for {name}.")
    assembly = product[f"{folder}/{name}.dll"]
    pdb = debug[f"{folder}/{name}.pdb"]
    if name == verify.TOOL:
        notice = verify.ROOT / "src" / name / "THIRD-PARTY-NOTICES"
        if product[notice.name] != notice.read_bytes() or product[f"{folder}/{name}.pdb"] != pdb:
            raise ValueError("Incorrect generator notices or symbols.")
    # The first 16 bytes of the portable #Pdb stream identify the matching CodeView record.
    header = pdb.find(b"#Pdb\0")
    offset = int.from_bytes(pdb[header - 8:header - 4], "little")
    if (not pdb.startswith(b"BSJB") or header < 8 or not header < offset <= len(pdb) - 20
            or not assembly.startswith(b"MZ") or b"RSDS" + pdb[offset:offset + 16] not in assembly
            or pdb.count(SOURCE_LINK_GUID) != 1 or pdb.count(b'{"documents":') != 1 or SOURCE_LINK not in pdb):
        raise ValueError(f"Incorrect portable symbols or Source Link for {name}.")


def verify_directory(directory: Path, expected: str) -> dict[str, bytes]:
    if not re.fullmatch("[0-9a-f]{64}", expected):
        raise ValueError("Supply an independent lowercase SHA-256 digest.")
    return verify_archives(read_archives(directory), expected)


def verify_archives(archives: dict[str, bytes], expected: str) -> dict[str, bytes]:
    if set(archives) != FILES or inventory_digest(archives) != expected:
        raise ValueError("Archive inventory digest mismatch.")
    for name in PRODUCTS:
        check_pair(name, archives[f"{name}.{VERSION}.nupkg"], archives[f"{name}.{VERSION}.snupkg"])
    return archives
