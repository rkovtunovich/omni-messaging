# Rehearse a preview release

The [manual workflow](../.github/workflows/publish-preview.yml) rehearses delivery of nine libraries and the optional generator. **Publication is disabled.** The workflow has read-only access to contents. The publishing job is disabled by a literal condition, has no dispatch option and lacks OIDC permission. No transfer origin or release approval is configured.

## Run the rehearsal

Use a full checkout, Git, Python 3.10+ and Docker with Linux containers. Run from the repository root. On Windows, use `py -3` in place of `python3`.

1. Run `python3 -B .github/ci/test_preview.py`. The [offline checks](../.github/ci/test_preview.py) also run in pull request CI.
2. Run `python3 -B -u .github/ci/preview.py rehearse --commit 10f8d5920f17cb22afbdcd6e217e22eee2833e3f --version 0.1.0-preview.1`.
3. Expect `disposable-rehearsal-passed`, 20 archives and `publicationAllowed: false`. Temporary files are removed on exit.

In GitHub Actions, select **Rehearse preview release** on protected `main` and choose `rehearse`. Enter the same full source commit and version, then select **Build and verify disposable packages only**. Confirm the verification job ran and inspect its result. Skipped jobs provide no evidence. The separate `verify-transfer` operation fails before any download until a reviewed transfer is configured.

The workflow revision can include later CI or documentation changes. The [runner](../.github/ci/preview.py) requires the reviewed source commit to be an ancestor of the checkout and both managed trees to match the reviewed baseline. The pinned SDK container restores dependencies, builds the solution, runs the tests and sample, then packs with public source metadata. A second container installs the generator and runs a package-only consumer with networking disabled. The rehearsal uses the source revision's repository README and a digest computed during that run. Neither establishes release approval.

## Verify supplied archives offline

Use `python3 -B .github/ci/preview.py verify --directory PATH --sha256 DIGEST` with an independently recorded inventory SHA-256. The directory must contain only the ten reviewed `.nupkg` and ten `.snupkg` files. Keep the trusted digest separate. Stop if the digest is unavailable or verification fails.

The [verifier](../.github/ci/preview_artifacts.py) reads the files without extracting, installing or running them. It checks names and hashes before parsing archives, then checks package identity and source, internal dependency versions, license, README presence, generator notices, assembly and symbol pairing and Source Link. Require `offline-archives-verified` and compare the returned version, commit and digest with the independent record. This mode does not build packages or grant publishing rights.

The digest covers UTF-8 JSON with sorted keys, two-space indentation, LF line endings and one trailing newline. The fields are `schemaVersion` (1), `repository` (public HTTPS URL), `commit`, `version`, `publicationAllowed` (false) and `archiveSha256` (exact file names mapped to lowercase SHA-256 hashes of the archive bytes). Keep this inventory outside the archive directory.

## Rehearse a sealed transfer

Use a package-only ZIP and two independently recorded SHA-256 values. The transfer hash covers the ZIP bytes. The handoff hash covers the archive inventory described above. Supply neither a private qualification bundle nor a digest taken from the download.

```sh
python3 -B .github/ci/preview_delivery.py rehearse --transfer PATH --sha256 TRANSFER_SHA256 --handoff-sha256 HANDOFF_SHA256
```

The ZIP must contain only the 20 regular files in sorted order, stored without compression, directories or comments. The [delivery tool](../.github/ci/preview_delivery.py) checks both digests, package metadata and symbols in memory. It simulates each multipart request in dependency order, sending a library or tool before its symbols. Expect `operation` set to `rehearse`, 20 archives, both original digests and `publicationAllowed` set to false. No build, upload, login or network connection is needed.

## Review the disabled publishing job

1. Require a separate release decision covering the exact source, version, qualification evidence, release notes and archive digests. Keep the original evidence in private immutable storage. A later, separately approved staging operation may expose **only** the package ZIP at `https://HOST/TRANSFER_SHA256.zip`. This is a public read location. Do not stage until disclosure is approved. The host and both hashes must be pinned in a reviewed change on protected `main`. No dispatch input can choose a URL.
2. With those pins, `verify-transfer` checks the full checkout, workflow identity, source and first run attempt. It fetches the exact ZIP over HTTPS without credentials or redirects and repeats verification and simulation. The separate publishing job depends on that check. Its staging step downloads the same digest again into an unused runner file before login. Neither job builds packages.
3. Before any activation, review the [GitHub environment](https://docs.github.com/en/actions/reference/workflows-and-actions/deployments-and-environments) `nuget-preview` for protected `main` only, required maintainer review, no tags and no administrator bypass. Require an exact [NuGet Trusted Publishing](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing) policy for this repository, `publish-preview.yml`, that environment, the ten literal IDs and the correct package owner. Review the dispatch choices, disabled condition, Python publication switch, tests and job permissions together. Only a separately authorized publishing job may receive `id-token: write`.
4. The prepared job uses a pinned NuGet login action. It rechecks the staged bytes after login and sends them directly to the [package](https://learn.microsoft.com/en-us/nuget/api/package-publish-resource) and [symbol](https://learn.microsoft.com/en-us/nuget/api/symbol-package-publish-resource) endpoints. The short-lived key belongs only in the upload step. Retain the per-archive HTTP status and digest receipts separately. Acceptance does not establish indexing or package availability.
5. On any mismatch, timeout, rejection or ambiguous response, stop. Reconcile the exact accepted archives before requesting separate recovery approval. Do not rerun the workflow to resolve uncertainty. Verify repository signatures, package and symbol indexing and a clean restore before announcing a version.

## Review changes

Review the complete workflow before changing `REVIEWED_WORKFLOW_SHA256` in the tests. It covers the UTF-8 workflow with LF line endings. Keep dispatch manual, require protected `main` in this repository and pin checkout without persisted credentials. Review any change to the source pin, managed tree, version, package list or payloads together with the [build verifier](../.github/ci/verify.py). Repeat the disposable build and sealed transfer checks with fresh inputs.
