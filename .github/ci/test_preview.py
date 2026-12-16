"""Offline regression checks for the preview workflow and artifact boundary."""

import hashlib
import io
import json
import os
import subprocess
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

import preview
import preview_artifacts as artifacts
import verify

REVIEWED_WORKFLOW_SHA256 = "e28c1e606a12a24ed84de42c6e4ca08f58521db12258ca51f9795f731fbb19d2"


def make_zip(entries: dict[str, bytes]) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as package:
        for name, content in entries.items():
            package.writestr(name, content)
    return output.getvalue()


def fixture(name: str, symbols: bool) -> dict[str, bytes]:
    tool = name == verify.TOOL
    folder = "tools/net10.0/any" if tool else "lib/net10.0"
    kind = "SymbolsPackage" if symbols else "DotnetTool" if tool else ""
    types = f'<packageTypes><packageType name="{kind}"/></packageTypes>' if kind else ""
    fields = "" if symbols else "<authors>OmniResourceSuite</authors><readme>README.md</readme><license>LICENSE</license>"
    entries = {
        f"{name}.nuspec": (
            f"<package><metadata><id>{name}</id><version>{artifacts.VERSION}</version>"
            f'<repository type="git" url="{artifacts.REPOSITORY}" commit="{artifacts.COMMIT}"/>'
            f"<projectUrl>{artifacts.REPOSITORY}</projectUrl>{types}{fields}</metadata></package>"
        ).encode(),
        "[Content_Types].xml": b"parts", "_rels/.rels": b"rels",
        "package/services/metadata/core-properties/nuget.psmdcp": b"properties",
    }
    identity = hashlib.sha256(name.encode()).digest()[:16]
    pdb = (b"BSJB" + (20).to_bytes(4, "little") + bytes(4) + b"#Pdb" + bytes(4) + identity
           + artifacts.SOURCE_LINK_GUID + artifacts.SOURCE_LINK)
    if not symbols:
        entries.update({
            "LICENSE": (verify.ROOT / "LICENSE").read_bytes(), "README.md": b"sample",
            f"{folder}/{name}.dll": b"MZRSDS" + identity, f"{folder}/{name}.xml": b"docs",
        })
        if tool:
            entries.update({f"{folder}/{part}": b"tool" for part in artifacts.TOOL_FILES})
            entries["THIRD-PARTY-NOTICES"] = (verify.ROOT / "src" / name / "THIRD-PARTY-NOTICES").read_bytes()
    if symbols or tool:
        entries[f"{folder}/{name}.pdb"] = pdb
    return entries


class PreviewTests(unittest.TestCase):
    def test_staged_license_and_notices_preserve_git_bytes_with_autocrlf(self):
        scratch = verify.ROOT / ".artifacts"
        scratch.mkdir(exist_ok=True)
        config = {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "core.autocrlf", "GIT_CONFIG_VALUE_0": "true"}
        with tempfile.TemporaryDirectory(dir=scratch) as work, mock.patch.dict(os.environ, config):
            verify.stage_source(Path(work))
            for name in ("LICENSE", f"src/{verify.TOOL}/THIRD-PARTY-NOTICES"):
                self.assertEqual(verify.git("show", f"HEAD:{name}"), (Path(work) / name).read_bytes())

    def test_workflow_matches_reviewed_read_only_manual_job(self):
        workflow = (verify.ROOT / ".github/workflows/publish-preview.yml").read_text(encoding="utf-8")
        self.assertEqual(REVIEWED_WORKFLOW_SHA256, hashlib.sha256(workflow.encode()).hexdigest(),
                         "Review all triggers, inputs, guards, permissions, checkout and steps before repinning.")
        ci = (verify.ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn("        run: python3 -B .github/ci/test_preview.py", ci.splitlines())

    def test_rejects_unreviewed_version_and_revision_before_running_commands(self):
        with mock.patch.object(verify, "git") as git, mock.patch.object(verify, "sdk") as sdk:
            for commit, version in (("main", artifacts.VERSION), (artifacts.COMMIT, "1.0.0"),
                                    ("0" * 40, artifacts.VERSION), (artifacts.COMMIT, artifacts.VERSION + "\n")):
                with self.assertRaises(ValueError):
                    preview.rehearse(commit, version)
            git.assert_not_called()
            sdk.assert_not_called()

    def test_rejects_unrelated_history_and_changed_baseline_before_build(self):
        with mock.patch.object(verify, "sdk") as sdk, mock.patch.object(verify, "git") as git:
            git.side_effect = subprocess.CalledProcessError(1, "git")
            with self.assertRaises(subprocess.CalledProcessError):
                preview.rehearse(artifacts.COMMIT, artifacts.VERSION)
            git.assert_called_once_with("merge-base", "--is-ancestor", artifacts.COMMIT, "HEAD")
            git.side_effect = None
            with mock.patch.object(verify, "managed_tree", return_value="0" * 40), self.assertRaises(ValueError):
                preview.rehearse(artifacts.COMMIT, artifacts.VERSION)
            sdk.assert_not_called()


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        scratch = verify.ROOT / ".artifacts"
        scratch.mkdir(exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.files = {
            f"{name}.{artifacts.VERSION}.{ext}": make_zip(fixture(name, ext == "snupkg"))
            for name in artifacts.PRODUCTS for ext in ("nupkg", "snupkg")
        }
        for name, payload in self.files.items():
            (self.root / name).write_bytes(payload)
        self.digest = artifacts.inventory_digest(self.files)
        self.name = artifacts.PRODUCTS[0]
        self.path = self.root / f"{self.name}.{artifacts.VERSION}.nupkg"

    def test_only_twenty_exact_archives_verified_offline(self):
        inventory = {
            "schemaVersion": 1, "repository": "https://github.com/rkovtunovich/omni-messaging",
            "commit": "10f8d5920f17cb22afbdcd6e217e22eee2833e3f", "version": "0.1.0-preview.1",
            "publicationAllowed": False,
            "archiveSha256": {key: hashlib.sha256(value).hexdigest() for key, value in self.files.items()},
        }
        expected = hashlib.sha256((json.dumps(inventory, indent=2, sort_keys=True) + "\n").encode()).hexdigest()
        self.assertEqual(20, len(self.files))
        with mock.patch("subprocess.run") as process, mock.patch("socket.create_connection") as connect:
            self.assertEqual(self.files, artifacts.verify_directory(self.root, expected))
            process.assert_not_called()
            connect.assert_not_called()

    def test_digest_and_changed_bytes_fail_before_zip_parsing(self):
        with mock.patch.object(artifacts, "check_pair") as parse:
            for invalid in ("", "0" * 64, self.digest.upper(), self.digest + " "):
                with self.assertRaises(ValueError):
                    artifacts.verify_directory(self.root, invalid)
            self.path.write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                artifacts.verify_directory(self.root, self.digest)
            parse.assert_not_called()

    def test_unexpected_file_and_missing_symbol(self):
        extra = self.root / "manifest.json"
        extra.touch()
        with self.assertRaises(ValueError):
            artifacts.verify_directory(self.root, self.digest)
        extra.unlink()
        self.path.with_suffix(".snupkg").unlink()
        with self.assertRaises(ValueError):
            artifacts.verify_directory(self.root, self.digest)

    def test_rejects_linked_archives_even_when_bytes_match(self):
        second = self.root.parent / (self.root.name + ".link")
        os.link(self.path, second)
        self.addCleanup(second.unlink)
        with self.assertRaises(ValueError):
            artifacts.verify_directory(self.root, self.digest)

    def test_rehashed_archive_still_requires_correct_metadata_and_safe_contents(self):
        spec = self.name + ".nuspec"
        for old in (self.name, artifacts.VERSION, artifacts.COMMIT, artifacts.REPOSITORY):
            with self.subTest(field=old):
                entries = fixture(self.name, False)
                entries[spec] = entries[spec].replace(old.encode(), b"wrong")
                self.reject_rehashed(self.path, entries)
        for key in ("LICENSE", "README.md", "../file", "license", "unreviewed.nuspec"):
            with self.subTest(entry=key):
                self.reject_rehashed(self.path, {**fixture(self.name, False), key: b""})

    def reject_rehashed(self, path, entries):
        changed = make_zip(entries)
        path.write_bytes(changed)
        digest = artifacts.inventory_digest({**self.files, path.name: changed})
        with self.assertRaises(ValueError):
            artifacts.verify_directory(self.root, digest)
        path.write_bytes(self.files[path.name])

    def test_rejects_mismatched_symbols_source_link_and_notices(self):
        entries = fixture(self.name, True)
        symbol = f"lib/net10.0/{self.name}.pdb"
        other = artifacts.PRODUCTS[1]
        swapped = fixture(other, True)[f"lib/net10.0/{other}.pdb"]
        for content in (swapped, entries[symbol].replace(artifacts.COMMIT.encode(), b"wrong")):
            self.reject_rehashed(self.path.with_suffix(".snupkg"), {**entries, symbol: content})
        tool = self.root / f"{verify.TOOL}.{artifacts.VERSION}.nupkg"
        self.reject_rehashed(tool, {**fixture(verify.TOOL, False), "THIRD-PARTY-NOTICES": b"wrong"})


if __name__ == "__main__":
    unittest.main()
