# Rehearse a preview release

The [manual workflow](../.github/workflows/publish-preview.yml) verifies a disposable build of nine libraries and the optional generator. Publication is disabled. There is no upload step, publishing environment, signing key or token exchange.

## Run the rehearsal

Use a full checkout, Git, Python 3.10+ and Docker with Linux containers. Run from the repository root. On Windows, use `py -3` in place of `python3`.

1. Run `python3 -B .github/ci/test_preview.py`. The [offline checks](../.github/ci/test_preview.py) also run in pull request CI.
2. Run `python3 -B -u .github/ci/preview.py rehearse --commit 10f8d5920f17cb22afbdcd6e217e22eee2833e3f --version 0.1.0-preview.1`.
3. Expect `disposable-rehearsal-passed`, 20 archives and `publicationAllowed: false`. Temporary files are removed on exit.

In GitHub Actions, select **Rehearse preview release** on protected `main`, enter the same full source commit and version, then select **Build and verify disposable packages only**. Confirm the verification job ran and inspect its result. Skipped jobs provide no evidence.

The workflow revision can include later CI or documentation changes. The [runner](../.github/ci/preview.py) requires the reviewed source commit to be an ancestor of the checkout and both managed trees to match the reviewed baseline. The pinned SDK container restores dependencies, builds the solution, runs the tests and sample, then packs with public source metadata. A second container installs the generator and runs a package-only consumer with networking disabled. The rehearsal uses the source revision's repository README and a digest computed during that run. Neither establishes release approval.

## Verify supplied archives offline

Use `python3 -B .github/ci/preview.py verify --directory PATH --sha256 DIGEST` with an independently recorded inventory SHA-256. The directory must contain only the ten reviewed `.nupkg` and ten `.snupkg` files. Keep the trusted digest separate. Stop if the digest is unavailable or verification fails.

The [verifier](../.github/ci/preview_artifacts.py) reads the files without extracting, installing or running them. It checks names and hashes before parsing archives, then checks package identity and source, internal dependency versions, license, README presence, generator notices, assembly and symbol pairing and Source Link. Require `offline-archives-verified` and compare the returned version, commit and digest with the independent record. This mode does not build packages or grant publishing rights.

The digest covers UTF-8 JSON with sorted keys, two-space indentation, LF line endings and one trailing newline. The fields are `schemaVersion` (1), `repository` (public HTTPS URL), `commit`, `version`, `publicationAllowed` (false) and `archiveSha256` (exact file names mapped to lowercase SHA-256 hashes of the archive bytes). Keep this inventory outside the archive directory.

## Review changes

Review the complete workflow before changing `REVIEWED_WORKFLOW_SHA256` in the tests. It covers the UTF-8 workflow with LF line endings. Keep dispatch manual, require protected `main` in this repository, pin checkout without persisted credentials and grant only read access to contents. Review any change to the source pin, managed tree, version, package list or payloads together with the [build verifier](../.github/ci/verify.py). Repeat both checks with fresh inputs.
