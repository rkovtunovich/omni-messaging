"""Check local Markdown links, executable instructions and excerpts without running guide text."""

from __future__ import annotations

import hashlib
import posixpath
import re
from textwrap import dedent

import verify

WALKTHROUGH = "docs/getting-started.md"
GUIDES = {
    "CONTRIBUTING.md", "SECURITY.md", WALKTHROUGH,
    "docs/delivery-guarantees.md", "docs/troubleshooting.md", "docs/upgrading.md",
}
DOC_CHECKS = "python3 -B .github/ci/check_docs.py\npython3 -B .github/ci/test_docs.py"
PACKAGE_CHECK = "python3 -u .github/ci/verify.py"
INSTRUCTIONS = {
    "README.md": [
        ("sh", "\n".join((verify.RESTORE, verify.COMPILE, verify.TEST, verify.RUN_SAMPLE))),
        ("text", verify.SUCCESS),
        ("sh", PACKAGE_CHECK),
    ],
    "CONTRIBUTING.md": [("sh", DOC_CHECKS)],
    "docs/preview-release.md": [
        ("sh", "python3 -B .github/ci/preview_delivery.py rehearse --transfer PATH "
               "--sha256 TRANSFER_SHA256 --handoff-sha256 HANDOFF_SHA256"),
    ],
}
LINK = re.compile(r"\[[^\]\n]*\]\(([^)\n]*)\)")
FENCE = re.compile(r"^```([\w+-]+)\n(.*?)^```$", re.MULTILINE | re.DOTALL)
SOURCES = {"csharp": ".cs", "yaml": ".yaml"}
REPORTING_GUIDE = "https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/report-privately"
REVIEWED_SECURITY_SHA256 = "5b409d5ff2eddaaa2c33f73aba1d29725482a91da2dc9f66f961072c28fb3bba"
SUPPORT_LINKS = {
    "README.md": {"SECURITY.md", "SECURITY.md#support", "CONTRIBUTING.md#bugs-and-feature-requests"},
    "CONTRIBUTING.md": {"SECURITY.md", "SECURITY.md#support"},
    "docs/troubleshooting.md": {"../SECURITY.md", "../CONTRIBUTING.md#bugs-and-feature-requests"},
}


def checkout_files() -> set[str]:
    paths = verify.git("ls-files", "-z", "--cached", "--others", "--exclude-standard").decode().split("\0")
    return {
        name for name in paths
        if (verify.ROOT / name).is_file() and (verify.ROOT / name).resolve().is_relative_to(verify.ROOT)
    }


def read_guides(files: set[str]) -> dict[str, str]:
    names = set(INSTRUCTIONS) | GUIDES | {p for p in files if p.startswith("docs/") and p.endswith(".md")}
    if missing := names - files:
        raise ValueError(f"Missing guides: {sorted(missing)}")
    return {name: (verify.ROOT / name).read_text(encoding="utf-8") for name in sorted(names)}


def local_path(name: str, link: str) -> str:
    path = link.partition("#")[0]
    return posixpath.normpath(posixpath.join(posixpath.dirname(name), path)) if path else name


def headings(prose: str) -> set[str]:
    titles = re.findall(r"^#{1,6} +(.+)$", prose, re.MULTILINE)
    return {re.sub(r"[^\w -]", "", title.lower()).replace(" ", "-") for title in titles}


def check_excerpt(name: str, text: str, block: re.Match[str], files: set[str]) -> None:
    before = text[:block.start()]
    line = before.count("\n") + 1
    links = LINK.findall(before.rstrip().rpartition("\n\n")[2])
    path = local_path(name, links[-1]) if links else ""
    if path not in files or not path.startswith(("src/", "tests/")) or not path.endswith(SOURCES[block[1]]):
        raise ValueError(f"{name}:{line}: link the preceding paragraph to the {block[1]} source file.")
    source = (verify.ROOT / path).read_text(encoding="utf-8").splitlines()
    excerpt = block[2].rstrip("\n")
    size = len(excerpt.splitlines())
    if not size or not any(
        dedent("\n".join(source[i:i + size])) == excerpt for i in range(len(source) - size + 1)
    ):
        raise ValueError(f"{name}:{line}: excerpt differs from {path}.")


def check_support(prose: dict[str, str]) -> None:
    visible = {name: re.sub(r"<!--.*?(?:-->|\Z)", "", text, flags=re.DOTALL) for name, text in prose.items()}
    for name, links in SUPPORT_LINKS.items():
        if not links.issubset(LINK.findall(visible[name])):
            raise ValueError(f"{name}: missing security or support link.")

    policy = prose["SECURITY.md"]
    routes = policy.partition("\n## Report privately\n")[2].partition("\n## ")[0]
    support = policy.partition("\n## Support\n")[2]
    if ("<!--" in policy or LINK.findall(routes) != [REPORTING_GUIDE]
            or set(LINK.findall(policy)) != {
                REPORTING_GUIDE, "docs/troubleshooting.md", "CONTRIBUTING.md#bugs-and-feature-requests",
            }):
        raise ValueError("SECURITY.md: review reporting links and hidden instructions.")

    checks = (
        (policy, "Keep details out of issues, pull requests, discussions and CI logs.", "confidentiality"),
        (routes, "**Security and quality** tab. If **Report a vulnerability** is available, "
                 "select it to open the private form.", "conditional GitHub form"),
        (routes, "Contact the maintainer through the private channel used to grant access.", "invited users"),
        (routes, "Keep the details private until you can reach the maintainer securely. "
                 "Do not open a public issue as a fallback.", "unavailable form"),
        (routes, "Coordinate disclosure with the maintainer", "coordinated disclosure"),
        (policy, "Remove secrets, connection strings, message contents, personal information", "redaction"),
        (support, "The repository owner (`rkovtunovich`) handles security triage and support "
                  "for the current source preview on `main`.", "maintainer"),
        (support, "Support is best effort. There is no guaranteed response or fix time.", "support limits"),
        (support, "For non-security bugs and feature requests, use GitHub Issues.", "ordinary issues"),
        (visible["CONTRIBUTING.md"], "Use GitHub Issues for non-security bugs and feature requests.", "issue scope"),
    )
    for section, instruction, purpose in checks:
        if instruction not in " ".join(section.split()):
            raise ValueError(f"Review the security and support policy for {purpose}.")


def check(guides: dict[str, str], files: set[str], workflow: str) -> int:
    prose = {name: FENCE.sub("", text) for name, text in guides.items()}
    anchors = {name: headings(body) for name, body in prose.items()}
    count = 0
    for name, text in guides.items():
        if not prose[name].startswith("# ") or not prose[name].partition("\n")[2].strip():
            raise ValueError(f"{name}: expected a title and guide content.")
        if re.search(r"^\s*(```|~~~)", prose[name], re.MULTILINE):
            raise ValueError(f"{name}: unsupported or unclosed code fence.")

        targets = set()
        for link in LINK.findall(prose[name]):
            if link.startswith("https://"):
                continue
            target = local_path(name, link)
            fragment = link.partition("#")[2]
            if not link or target not in files or (fragment and fragment not in anchors.get(target, set())):
                raise ValueError(f"{name}: broken link to {link!r}.")
            targets.add(target)
        if name == "README.md" and not GUIDES <= targets:
            raise ValueError(f"README.md: missing links to {sorted(GUIDES - targets)}.")

        instructions = []
        languages = set()
        for block in FENCE.finditer(text):
            if block[1] in SOURCES:
                check_excerpt(name, text, block, files)
                languages.add(block[1])
                count += 1
            else:
                instructions.append((block[1], block[2].removesuffix("\n")))
        if name == WALKTHROUGH and languages != SOURCES.keys():
            raise ValueError(f"{name}: show both the AsyncAPI and C# examples.")
        if instructions != INSTRUCTIONS.get(name, []):
            raise ValueError(f"{name}: commands or expected output differ from CI.")

    check_support(prose)
    # Required sentences alone cannot exclude contradictory instructions or alternate contact routes.
    if hashlib.sha256(guides["SECURITY.md"].encode("utf-8")).hexdigest() != REVIEWED_SECURITY_SHA256:
        raise ValueError("SECURITY.md: review the complete policy before updating REVIEWED_SECURITY_SHA256.")
    runs = {line.strip() for line in workflow.splitlines()}
    for command in [*DOC_CHECKS.splitlines(), PACKAGE_CHECK]:
        if f"run: {command}" not in runs:
            raise ValueError(f"CI is missing the documented command: {command}")
    return count


def main() -> None:
    files = checkout_files()
    guides = read_guides(files)
    workflow = (verify.ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    count = check(guides, files, workflow)
    print(f"Verified {len(guides)} developer guides, local links, CI commands and {count} source excerpts.")
    print("Verified security and support instructions offline. GitHub reporting availability was not checked.")


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        raise SystemExit(str(error)) from error
