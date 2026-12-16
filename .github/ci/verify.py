"""Verify the managed Git tree, then test source and package consumption in fresh SDK containers."""

from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
import tempfile
import zipfile
from pathlib import Path
from xml.etree import ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
MANAGED_TREE = "304b5f8ff504963b2233fd8fef0fe9dbb7499e28"
SDK = "mcr.microsoft.com/dotnet/sdk@sha256:90e7fd8e883c907d946b623372587fbca8c4f89e10823881f38409610c907fde"
SAMPLE = Path("tests/SharedMessaging.CleanRoom")
SOLUTION = "OmniResourceSuite.Messaging.slnx"
TOOL = "OmniResourceSuite.Messaging.CodeGen"
CONTRACTS = "CleanRoom.Synthetic.Contracts"

RESTORE = f"dotnet restore {SOLUTION} --configfile NuGet.config"
COMPILE = f"dotnet build {SOLUTION} -c Release --no-restore"
TEST = f"dotnet test {SOLUTION} -c Release --no-build --no-restore"
RUN_SAMPLE = f"dotnet run --project {SAMPLE.as_posix()}/app -c Release --no-build --no-restore"
SUCCESS = "Shared messaging clean-room package smoke test passed."

BUILD = f"""
cp -R /source/. .
dotnet --version
{RESTORE} "${{@:2}}"
dotnet restore "$1" --configfile NuGet.config --locked-mode "${{@:2}}"
{COMPILE} "${{@:2}}"
{TEST} --logger trx --results-directory /result/tests
{RUN_SAMPLE} | tee /tmp/sample.log
grep -Fxq '{SUCCESS}' /tmp/sample.log
dotnet pack "$1" -c Release --no-build --no-restore -o /result/products "${{@:2}}"
mkdir /result/locks /result/restore
find src tests/SharedMessaging.CleanRoom -name packages.lock.json -exec cp --parents -t /result/locks -- {{}} +
find "$NUGET_PACKAGES" -name '*.nupkg' -exec cp -t /result/restore -- {{}} +
"""

CONSUME = """
cp -R /source/. .
mkdir /tmp/contracts
dotnet tool install OmniResourceSuite.Messaging.CodeGen --version "$1" --tool-path /tmp/tools --configfile NuGet.config
/tmp/tools/omniresourcesuite-messaging-codegen --spec contracts/clean-room.events.yaml \
    --output contracts/Generated --field-ids contracts/field-ids.json --root-namespace CleanRoom.Synthetic \
    --package-name CleanRoom.Synthetic.Contracts --catalog-module CleanRoom.Synthetic.Contracts \
    --registration-method AddCleanRoomSyntheticContracts --profiles neutral
cp contracts/THIRD-PARTY-NOTICES contracts/Generated/
dotnet restore contracts --configfile NuGet.config
dotnet pack contracts -c Release --no-restore -o /tmp/contracts
dotnet restore app --configfile NuGet.config
dotnet restore app --configfile NuGet.config --locked-mode
dotnet run --project app -c Release --no-restore
"""


def git(*args: str, data: bytes = b"") -> bytes:
    return subprocess.check_output(["git", *args], cwd=ROOT, input=data, timeout=30)


def managed_tree(revision: str) -> str:
    # The baseline belongs to this repository. Keep independent guides, examples and CI outside it.
    roots = ["src", "tests", "Directory.Build.props", "Directory.Build.targets", "Directory.Packages.props",
             "global.json", "NuGet.config", SOLUTION, "LICENSE", "THIRD-PARTY-NOTICES"]
    entries = git("ls-tree", "-z", revision, "--", *roots)
    return git("mktree", "-z", data=entries).decode().strip()


def stage_source(target: Path) -> None:
    tree = managed_tree("HEAD")
    if tree != MANAGED_TREE:
        raise SystemExit(f"Managed source drift ({tree}). A reviewed source update is required.")
    # The managed tree excludes .gitattributes. Preserve reviewed blob bytes even on Windows.
    snapshot = git("-c", "core.autocrlf=false", "archive", "--format=zip", tree)
    with zipfile.ZipFile(io.BytesIO(snapshot)) as archive:
        archive.extractall(target)
    print(f"Verified managed tree {tree}.")


def sdk(source: Path, script: str, argument: str, *properties: str,
        output: Path | None = None, feed: Path | None = None) -> None:
    user = "1654:1654" if os.name == "nt" else f"{os.getuid()}:{os.getgid()}"
    args = ["docker", "run", "--rm", "--user", user,
            "-e", "HOME=/tmp/home", "-e", "NUGET_PACKAGES=/tmp/cache", "-e", "DOTNET_CLI_TELEMETRY_OPTOUT=1",
            "--mount", f"type=bind,source={source},target=/source,readonly"]
    if output is not None:
        args += ["--mount", f"type=bind,source={output},target=/result"]
    if feed is not None:
        args += ["--network=none", "--mount", f"type=bind,source={feed},target=/feed,readonly"]
    command = "mkdir -p /tmp/home /tmp/cache /tmp/build; cd /tmp/build\n" + script
    subprocess.run([*args, SDK, "bash", "-euo", "pipefail", "-c", command, "verify", argument, *properties],
                   check=True, timeout=600)


def verify_tests(results: Path) -> None:
    suites: dict[str, int] = {}
    for report in results.glob("*.trx"):
        for case in ET.parse(report).findall("./{*}Results/{*}UnitTestResult"):
            if case.get("outcome") != "Passed":
                raise SystemExit(f"Test did not pass: {case.get('testName')}")
            name = case.attrib["testName"].split(".")
            suite = ".".join(name[:-2])
            suites[suite] = suites.get(suite, 0) + 1
    runtime = "Infrastructure.Messaging.Runtime.UnitTests."
    sqlite = "Infrastructure.Messaging.Idempotency.Sqlite.IntegrationTests"
    if (sum(n for name, n in suites.items() if name.startswith(runtime)) != 8
            or suites.get(sqlite) != 4 or sum(suites.values()) != 12):
        raise SystemExit(f"Unexpected test discovery: {suites}")
    print("Verified 8 Runtime tests and 4 SQLite tests.")


def prepare_feed(source: Path, result: Path, feed: Path, version: str) -> list[str]:
    products = sorted(p.parent.name for p in (source / "src").glob("*/*.csproj"))
    expected = {f"{name}.{version}.nupkg" for name in products}
    if len(products) != 10 or {p.name for p in (result / "products").iterdir()} != expected:
        raise SystemExit("Unexpected package set.")
    for name in expected:
        path = result / "products" / name
        with zipfile.ZipFile(path) as package:
            if package.read("LICENSE") != (source / "LICENSE").read_bytes():
                raise SystemExit(f"Incorrect license in {name}.")
            if name == f"{TOOL}.{version}.nupkg":
                notice = source / "src" / TOOL / "THIRD-PARTY-NOTICES"
                if package.read(notice.name) != notice.read_bytes():
                    raise SystemExit("Incorrect generator notices.")
        shutil.copyfile(path, feed / name)
    # Only dependencies of the libraries, generator and sample enter the offline feed.
    dependencies = set()
    for lock in (result / "locks").rglob("packages.lock.json"):
        graph = json.loads(lock.read_bytes())["dependencies"]["net10.0"]
        for package, entry in graph.items():
            if entry["type"] != "Project":
                dependencies.add(f"{package}.{entry['resolved']}.nupkg".lower())
    for name in dependencies:
        shutil.copyfile(result / "restore" / name, feed / name)
    print(f"Verified {len(products)} packages. Staged {len(dependencies)} external dependencies.")
    return products


def prepare_consumer(source: Path, target: Path, products: list[str], version: str) -> None:
    shutil.copytree(source / SAMPLE, target)
    for name in ("global.json", "Directory.Build.props", "Directory.Build.targets", "LICENSE"):
        shutil.copyfile(source / name, target / name)
    (target / "NuGet.config").write_text(
        '<configuration><packageSources><clear/><add key="local" value="/feed"/>'
        '<add key="contracts" value="/tmp/contracts"/></packageSources></configuration>\n', encoding="utf-8")
    versions = ET.parse(source / "Directory.Packages.props")
    group = ET.SubElement(versions.getroot(), "ItemGroup")
    for name in [*products, CONTRACTS]:
        ET.SubElement(group, "PackageVersion", Include=name, Version=version)
    versions.write(target / "Directory.Packages.props", encoding="utf-8")
    for path in target.glob("*/*.csproj"):
        project = ET.parse(path)
        root = project.getroot()
        if path.stem == CONTRACTS:
            root.find("./PropertyGroup/IsPackable").text = "true"
            ET.SubElement(root.find("./PropertyGroup"), "Version").text = version
            root.remove(root.find("./Target[@Name='GenerateWidgetContracts']"))
        for group in root.findall("ItemGroup"):
            for ref in group.findall("ProjectReference"):
                original = Path(ref.attrib["Include"])
                name = CONTRACTS if original.stem == CONTRACTS else original.parent.name
                group.remove(ref)
                if name != TOOL:
                    ET.SubElement(group, "PackageReference", Include=name)
        if root.findall(".//ProjectReference"):
            raise SystemExit(f"Source dependency in {path.name}.")
        project.write(path, encoding="utf-8")


def main() -> None:
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory).resolve()
        source, result, feed, consumer = (work / name for name in ("source", "result", "feed", "consumer"))
        result.mkdir()
        feed.mkdir()
        stage_source(source)
        version = ET.parse(source / "Directory.Build.props").findtext(".//Version")
        if not version:
            raise SystemExit("Missing build version.")
        sdk(source, BUILD, SOLUTION, output=result)
        verify_tests(result / "tests")
        products = prepare_feed(source, result, feed, version)
        prepare_consumer(source, consumer, products, version)
        sdk(consumer, CONSUME, version, feed=feed)
        print("Package-only sample passed with networking disabled.")


if __name__ == "__main__":
    main()
