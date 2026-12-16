# Contributing

For suspected vulnerabilities, follow the [private reporting instructions](SECURITY.md). Keep the report and any proposed fix out of issues and pull requests until the maintainer agrees to disclosure.

## Bugs and feature requests

Use GitHub Issues for non-security bugs and feature requests. Search existing issues first. For a bug, include the checkout revision, SDK version, expected result, actual result and a small synthetic reproduction based on the [widget sample](docs/getting-started.md). For a feature, describe the use case and what you want to do. Omit credentials, private endpoints, personal data and real messages.

See [support and response expectations](SECURITY.md#support). If you discover a possible vulnerability while preparing an example, stop and report it privately.

## Documentation, examples and CI

These files are maintained here. Work on a branch from `main` and open a pull request against `main`. Keep independent examples outside the managed `src/` and `tests/` trees. Describe what you checked and any services a reader would need.

With Git and Python 3.10+ available, run the documentation checks from the repository root. On Windows, replace `python3` with `py -3`.

```sh
python3 -B .github/ci/check_docs.py
python3 -B .github/ci/test_docs.py
```

The [checker](.github/ci/check_docs.py) reads the working tree. Use relative Markdown links and link to the source file in the paragraph immediately before each C# or YAML excerpt. Copy complete, consecutive lines. The checker compares the quickstart commands with the [build verifier](.github/ci/verify.py). CI runs the reviewed commands, never shell text extracted from Markdown.

When changing the security or support policy, review the reporting instructions, support links and [regression tests](.github/ci/test_docs.py) together. Review the entire policy for conflicting advice and alternate contact routes before updating `REVIEWED_SECURITY_SHA256` in the checker. It covers the UTF-8 text of `SECURITY.md` with LF line endings. These checks run offline. A passing check cannot confirm that GitHub offers the reporting form.

Run the [sample](README.md#run-the-sample) when changing its instructions. The [package check](README.md#verify-the-packages) builds the committed snapshot at `HEAD`. Both documentation and packages are checked in the [Build, test and verify packages job](.github/workflows/ci.yml).

For release tooling, follow the [preview rehearsal guide](docs/preview-release.md). The manual workflow builds disposable packages and cannot publish them.

## Framework changes

The libraries, generator, tests including the widget sample, solution, root build inputs, license and notices arrive as a reviewed snapshot. A change to these files starts as a **proposal**. Use the following steps for non-security changes. Coordinate security fixes privately with the maintainer.

1. Open an issue or proposal pull request here. Include a failing case, the intended behavior and a regression test if possible. Identify any third-party material, co-authors and required notices.
2. A maintainer reviews the proposal as untrusted input. Before a port, agree privately on permission to use the work in the upstream commercial application and to redistribute it here under the [MIT license](LICENSE). Confirm the GitHub handle you want credited. Keep permission records private.
3. The maintainer ports accepted changes and regression tests to the upstream source, preserves attribution and validates affected consumers. The proposal itself stays out of `main`.
4. A reviewed snapshot brings the change back. The maintainer checks the exported change against the proposal and verifies credit in [THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES). The current import format supports one approved handle per import. If more credit or other terms are needed, the maintainer pauses the import until all obligations can be preserved.
