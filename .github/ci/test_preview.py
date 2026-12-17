"""Offline regression checks for the preview workflow and artifact boundary."""

import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import zipfile
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

import preview
import preview_artifacts as artifacts
import preview_delivery as delivery
import verify

REVIEWED_WORKFLOW_SHA256 = "80f96935411b469c37353b487d5852c977b802330b223627302b0b5c91bd4116"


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

    def test_workflow_matches_reviewed_manual_jobs_with_publication_disabled(self):
        workflow = (verify.ROOT / ".github/workflows/publish-preview.yml").read_text(encoding="utf-8")
        self.assertIsNone(delivery.APPROVED)
        self.assertIs(delivery.PUBLICATION_ENABLED, False)
        self.assertNotIn("id-token:", workflow)
        self.assertNotIn(": write", workflow)
        self.assertIn("options: [rehearse, verify-transfer]", workflow)
        self.assertIn("false && needs.verify-transfer.result == 'success'", workflow)
        self.assertIn("environment: nuget-preview", workflow)
        self.assertLess(workflow.index("preview_delivery.py stage"), workflow.index("uses: NuGet/login@"))
        self.assertLess(workflow.index("uses: NuGet/login@"), workflow.index("preview_delivery.py publish"))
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


def transfer_zip(files: dict[str, bytes]) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        for name, data in sorted(files.items()):
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.external_attr = 0o100444 << 16
            archive.writestr(info, data)
    return output.getvalue()


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        scratch = verify.ROOT / ".artifacts"
        scratch.mkdir(exist_ok=True)
        work = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.files = {
            f"{name}.{artifacts.VERSION}.{ext}": make_zip(fixture(name, ext == "snupkg"))
            for name in artifacts.PRODUCTS for ext in ("nupkg", "snupkg")
        }
        self.data = transfer_zip(self.files)
        self.pin = delivery.Approval("transfer.example.invalid", delivery.sha256(self.data),
                                     artifacts.inventory_digest(self.files))
        self.path = self.root / (self.pin.transfer + ".zip")
        context = {
            "GITHUB_ACTIONS": "true", "GITHUB_EVENT_NAME": "workflow_dispatch",
            "GITHUB_REPOSITORY": delivery.REPOSITORY, "GITHUB_REPOSITORY_ID": "1498942930",
            "GITHUB_REF": "refs/heads/main", "GITHUB_REF_PROTECTED": "true", "GITHUB_RUN_ATTEMPT": "1",
            "GITHUB_WORKFLOW_REF": delivery.REPOSITORY + "/.github/workflows/publish-preview.yml@refs/heads/main",
            "GITHUB_SHA": "a" * 40, "RUNNER_TEMP": str(self.root),
        }
        self.patch(mock.patch.dict(os.environ, context, clear=True))
        self.http = self.patch(mock.patch("http.client.HTTPSConnection"))
        self.git = self.patch(mock.patch.object(verify, "git", return_value=b"a" * 40))
        self.patch(mock.patch.object(verify, "managed_tree", return_value=verify.MANAGED_TREE))

    def patch(self, patcher):
        value = patcher.start()
        self.addCleanup(patcher.stop)
        return value

    def invoke(self, mode):
        arguments = ["--commit", artifacts.COMMIT, "--version", artifacts.VERSION]
        if mode == "rehearse":
            arguments = ["--transfer", str(self.path), "--sha256", self.pin.transfer,
                         "--handoff-sha256", self.pin.handoff]
        output = io.StringIO()
        with mock.patch.object(sys, "argv", ["delivery", mode, *arguments]), redirect_stdout(output):
            delivery.main()
        return [json.loads(line) for line in output.getvalue().splitlines()]

    def test_default_rejects_every_hosted_path_before_git_network_or_delivery(self):
        for mode in ("check", "stage", "publish"):
            with self.assertRaisesRegex(ValueError, "disabled"):
                self.invoke(mode)
        self.git.assert_not_called()
        self.http.assert_not_called()
        self.path.write_bytes(self.data)
        report, = self.invoke("rehearse")
        self.assertFalse(report["publicationAllowed"])
        self.assertEqual(20, report["archives"])
        self.http.assert_not_called()

    def test_independent_hashes_and_inventory_are_required_before_simulation(self):
        for data, digest, handoff in (
            (self.data, "0" * 64, self.pin.handoff),
            (self.data, self.pin.transfer, "0" * 64),
            (self.data, self.pin.transfer, self.pin.handoff.upper()),
        ):
            with self.assertRaises(ValueError):
                delivery.read_transfer(data, digest, handoff)
        for data in (transfer_zip({**self.files, "manifest.json": b"private"}),
                     transfer_zip(dict(list(self.files.items())[1:])), self.data + b"extra", b"extra" + self.data):
            with self.assertRaises(ValueError):
                delivery.read_transfer(data, delivery.sha256(data), self.pin.handoff)
        self.http.assert_not_called()

    def test_rejects_forks_tags_reruns_and_other_workflows_even_with_pins(self):
        self.patch(mock.patch.object(delivery, "APPROVED", self.pin))
        for key, invalid in (
            ("GITHUB_REPOSITORY", "fork/project"), ("GITHUB_REPOSITORY_ID", "0"),
            ("GITHUB_REF", "refs/tags/main"), ("GITHUB_REF_PROTECTED", "false"),
            ("GITHUB_EVENT_NAME", "pull_request"), ("GITHUB_RUN_ATTEMPT", "2"),
            ("GITHUB_WORKFLOW_REF", "other"), ("GITHUB_SHA", "b" * 40),
        ):
            with self.subTest(key=key), mock.patch.dict(os.environ, {key: invalid}), self.assertRaises(ValueError):
                self.invoke("check")
        with self.assertRaisesRegex(ValueError, "disabled"):
            self.invoke("stage")
        self.http.assert_not_called()

    def test_mocked_jobs_recheck_the_same_bytes_and_reject_substitution_after_login(self):
        self.patch(mock.patch.object(delivery, "APPROVED", self.pin))
        self.patch(mock.patch.object(delivery, "PUBLICATION_ENABLED", True))
        connection = self.http.return_value
        response = connection.getresponse.return_value
        response.status = 302
        with self.assertRaisesRegex(ValueError, "Redirects"):
            self.invoke("check")
        response.status = 200
        response.read.return_value = self.data
        self.invoke("check")
        self.invoke("stage")
        self.assertEqual(self.data, self.path.read_bytes())
        connection.request.assert_called_with("GET", f"/{self.pin.transfer}.zip")
        with self.assertRaises(FileExistsError):
            self.invoke("stage")
        self.http.reset_mock()
        with self.assertRaisesRegex(ValueError, "Missing short-lived"):
            self.invoke("publish")
        self.path.write_bytes(self.data + b"changed")
        with mock.patch.dict(os.environ, {"NUGET_API_KEY": "fixture-reference"}), self.assertRaises(ValueError):
            self.invoke("publish")
        self.http.assert_not_called()
        self.path.write_bytes(self.data)
        response.status = 201
        with mock.patch.dict(os.environ, {"NUGET_API_KEY": "fixture-reference"}):
            reports = self.invoke("publish")
        self.assertEqual(21, len(reports))
        self.assertNotIn("fixture-reference", json.dumps(reports))
        self.assertEqual(20, connection.request.call_count)
        for index, call in enumerate(connection.request.call_args_list):
            method, endpoint, body, headers = call.args
            self.assertEqual("PUT", method)
            self.assertEqual("/api/v2/symbolpackage" if index % 2 else "/api/v2/package", endpoint)
            self.assertEqual("fixture-reference", headers["X-NuGet-ApiKey"])
            name = reports[index]["archive"]
            self.assertIn(self.files[name], body)
            self.assertEqual(delivery.sha256(self.files[name]), reports[index]["sha256"])
        self.assertEqual(set(self.files), {entry["archive"] for entry in reports[:-1]})
        self.assertEqual([mock.call("www.nuget.org", timeout=45)] * 20, self.http.call_args_list)

    def test_uncertain_or_rejected_symbol_stops_without_retry_or_disclosing_response(self):
        for result in (TimeoutError("sensitive"), 302, 409, 500, 202):
            put = mock.Mock(side_effect=[202, result])
            with self.assertRaisesRegex(ValueError, "Stop and reconcile") as error:
                delivery.send_pairs(self.files, put)
            self.assertNotIn("sensitive", str(error.exception))
            self.assertEqual(2, put.call_count)

    def test_nuspec_dependencies_precede_dependents_and_a_cycle_blocks_every_request(self):
        consumer, dependency = artifacts.PRODUCTS[:2]

        def reference(product, required):
            entries = fixture(product, False)
            spec = product + ".nuspec"
            relation = f'<dependency id="{required}" version="{artifacts.VERSION}"/>'.encode()
            entries[spec] = entries[spec].replace(b"</metadata>", relation + b"</metadata>")
            self.files[f"{product}.{artifacts.VERSION}.nupkg"] = make_zip(entries)

        reference(consumer, dependency)
        order = delivery.delivery_order(self.files)
        self.assertLess(order.index(f"{dependency}.{artifacts.VERSION}.snupkg"),
                        order.index(f"{consumer}.{artifacts.VERSION}.nupkg"))
        reference(dependency, consumer)
        request = mock.Mock()
        with self.assertRaises(ValueError):
            delivery.send_pairs(self.files, request)
        request.assert_not_called()


if __name__ == "__main__":
    unittest.main()
