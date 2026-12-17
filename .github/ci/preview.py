"""Rehearse a disposable preview build or verify an independently qualified archive set offline."""

from __future__ import annotations

import argparse
import json
import subprocess
import tempfile
import zipfile
from pathlib import Path
from xml.etree import ElementTree as ET

import preview_artifacts as artifacts
import preview_delivery as delivery
import verify
from preview_artifacts import COMMIT, REPOSITORY, VERSION


def build_properties(source: Path) -> list[str]:
    (source / "README.md").write_bytes(verify.git("show", f"{COMMIT}:README.md"))
    (source / "public-source.json").write_bytes(artifacts.SOURCE_LINK)
    (source / "Readme.targets").write_text(
        """<Project>
  <ItemGroup Condition="'$(IsPackable)' == 'true'">
    <None Include="/source/README.md" Pack="true" PackagePath="README.md" />
  </ItemGroup>
</Project>
""", encoding="utf-8")
    return [
        f"-p:Version={VERSION}", f"-p:PackageProjectUrl={REPOSITORY}", "-p:RepositoryType=git",
        f"-p:RepositoryUrl={REPOSITORY}", f"-p:RepositoryCommit={COMMIT}", "-p:PathMap=/tmp/build/=/_/",
        "-p:SourceLink=/source/public-source.json", "-p:IncludeSymbols=true", "-p:SymbolPackageFormat=snupkg",
        "-p:CopyOutputSymbolsToPublishDirectory=true", "-p:CustomAfterMicrosoftCommonTargets=/source/Readme.targets",
        "-p:PackageReadmeFile=README.md",
    ]


def rehearse(commit: str, version: str) -> str:
    if (commit, version) != (COMMIT, VERSION):
        raise ValueError("The source commit and version must match the reviewed preview.")
    verify.git("merge-base", "--is-ancestor", COMMIT, "HEAD")
    if verify.managed_tree(COMMIT) != verify.MANAGED_TREE:
        raise ValueError("The reviewed commit no longer matches the managed source baseline.")
    scratch = verify.ROOT / ".artifacts"
    scratch.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch) as temporary:
        work = Path(temporary)
        source, result, feed, consumer = (work / name for name in ("source", "result", "feed", "consumer"))
        result.mkdir()
        feed.mkdir()
        verify.stage_source(source)
        verify.sdk(source, verify.BUILD, verify.SOLUTION, *build_properties(source), output=result)
        verify.verify_tests(result / "tests")
        products = result / "products"
        digest = artifacts.inventory_digest(artifacts.read_archives(products))
        pairs = work / "handoff"
        products.rename(pairs)
        checked = artifacts.verify_directory(pairs, digest)
        delivery.simulate(checked)
        products.mkdir()
        for name, data in checked.items():
            if name.endswith(".nupkg"):
                (products / name).write_bytes(data)
        names = verify.prepare_feed(source, result, feed, VERSION)
        verify.prepare_consumer(source, consumer, names, VERSION)
        verify.sdk(consumer, verify.CONSUME, VERSION, feed=feed)
        return digest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="operation", required=True)
    build = commands.add_parser("rehearse", allow_abbrev=False)
    build.add_argument("--commit", required=True)
    build.add_argument("--version", required=True)
    check = commands.add_parser("verify", allow_abbrev=False)
    check.add_argument("--directory", required=True, type=Path)
    check.add_argument("--sha256", required=True)
    args = parser.parse_args()
    if args.operation == "rehearse":
        digest = rehearse(args.commit, args.version)
        status = "disposable-rehearsal-passed"
    else:
        artifacts.verify_directory(args.directory, args.sha256)
        digest = args.sha256
        status = "offline-archives-verified"
    print(json.dumps({
        "status": status, "publicationAllowed": False, "commit": COMMIT, "version": VERSION,
        "archives": len(artifacts.FILES), "handoffSha256": digest,
    }, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.SubprocessError, zipfile.BadZipFile, ET.ParseError) as error:
        raise SystemExit(str(error)) from error
