"""Exercise documentation failures using in-memory edits to the checked guides."""

import unittest

import check_docs
import verify


class GuideTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.files = check_docs.checkout_files()
        cls.guides = check_docs.read_guides(cls.files)
        cls.workflow = (verify.ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")

    def reject(self, name, text, reason):
        with self.assertRaisesRegex(ValueError, reason):
            check_docs.check({**self.guides, name: text}, self.files, self.workflow)

    def test_current_guides_and_workflow(self):
        self.assertGreater(check_docs.check(self.guides, self.files, self.workflow), 0)

    def test_missing_guide(self):
        with self.assertRaisesRegex(ValueError, "Missing guides"):
            check_docs.read_guides(self.files - {"SECURITY.md"})

    def test_transfer_requires_the_offline_command_and_independent_hashes(self):
        name = "docs/preview-release.md"
        with self.assertRaisesRegex(ValueError, "Missing guides"):
            check_docs.read_guides(self.files - {name})
        for original, replacement in (("rehearse --transfer", "publish --transfer"),
                                      ("--handoff-sha256 HANDOFF_SHA256", "")):
            self.reject(name, self.guides[name].replace(original, replacement), "commands or expected output")

    def test_missing_readme_link(self):
        self.reject("README.md", self.guides["README.md"].replace("(docs/upgrading.md)", "(LICENSE)"),
                    "missing links")

    def test_reporting_and_support_routes_are_distinct(self):
        policy = self.guides["SECURITY.md"]
        for original, replacement, reason in (
            ("Keep details out of", "Send details to", "confidentiality"),
            ("If **Report a vulnerability** is available", "**Report a vulnerability** is enabled", "conditional GitHub"),
            ("private channel used to grant access", "public tracker", "invited users"),
            ("Do not open a public issue", "Open a public issue", "unavailable form"),
            ("Coordinate disclosure", "Skip review", "coordinated disclosure"),
            ("Remove secrets", "Attach secrets", "redaction"),
            ("handles security triage", "delegates security triage", "maintainer"),
            ("no guaranteed response", "a guaranteed response", "support limits"),
            ("non-security bugs", "security bugs", "ordinary issues"),
            (check_docs.REPORTING_GUIDE, "https://example.invalid/report", "reporting links"),
        ):
            with self.subTest(reason=reason):
                self.reject("SECURITY.md", policy.replace(original, replacement), reason)

    def test_no_hidden_or_alternate_reporting_destinations(self):
        policy = self.guides["SECURITY.md"]
        self.reject("SECURITY.md", policy + "\n[Send a report](https://example.invalid)", "reporting links")
        self.reject("SECURITY.md", policy.replace("## Report privately", "<!--\n## Report privately") + "\n-->",
                    "hidden instructions")

    def test_additional_instructions_require_review_even_when_required_text_is_intact(self):
        for addition in (
            "[Send a private report][report]\n\n[report]: https://example.invalid/",
            "Contact <https://example.invalid/>",
            "Email security@example.invalid",
            "If the form is missing, submit details in an issue.",
        ):
            with self.subTest(addition=addition):
                self.reject("SECURITY.md", self.guides["SECURITY.md"] + "\n" + addition + "\n",
                            "review the complete policy")

    def test_readers_can_find_both_routes(self):
        for name, target in (("README.md", "SECURITY.md"), ("CONTRIBUTING.md", "SECURITY.md#support"),
                             ("docs/troubleshooting.md", "../SECURITY.md")):
            with self.subTest(name=name):
                self.reject(name, self.guides[name].replace(f"({target})", "(https://example.invalid)"),
                            "security or support link")
        self.reject("CONTRIBUTING.md", self.guides["CONTRIBUTING.md"].replace("non-security bugs", "all bugs"),
                    "issue scope")
        issue_rule = "Use GitHub Issues for non-security bugs and feature requests."
        self.reject("CONTRIBUTING.md", self.guides["CONTRIBUTING.md"].replace(issue_rule, f"<!-- {issue_rule} -->"),
                    "issue scope")

    def test_broken_relative_links(self):
        for link in ("../readme.md", "../../README.md", "missing.md", "../README.md#missing"):
            with self.subTest(link=link):
                self.reject(check_docs.WALKTHROUGH, self.guides[check_docs.WALKTHROUGH] + f"\n[see]({link})",
                            "broken link")

    def test_changed_commands_and_output(self):
        for instruction in (verify.RESTORE, verify.TEST, verify.SUCCESS, check_docs.PACKAGE_CHECK):
            with self.subTest(instruction=instruction):
                changed = self.guides["README.md"].replace(instruction, instruction + "\nextra instruction")
                self.reject("README.md", changed, "commands or expected output")

    def test_command_removed_from_workflow(self):
        with self.assertRaisesRegex(ValueError, "CI is missing"):
            check_docs.check(self.guides, self.files, self.workflow.replace(check_docs.PACKAGE_CHECK, ""))

    def test_stale_excerpts(self):
        for language in ("yaml", "csharp"):
            with self.subTest(language=language):
                start = f"```{language}\n"
                changed = self.guides[check_docs.WALKTHROUGH].replace(start, start + "stale line\n", 1)
                self.reject(check_docs.WALKTHROUGH, changed, "excerpt differs")

    def test_excerpt_without_source(self):
        changed = self.guides[check_docs.WALKTHROUGH] + "\nExample\n\n```csharp\nreturn;\n```\n"
        self.reject(check_docs.WALKTHROUGH, changed, "preceding paragraph")

    def test_missing_walkthrough_examples(self):
        self.reject(check_docs.WALKTHROUGH, "# Walkthrough\n\nNo examples.\n", "show both")

    def test_unclosed_code_fence(self):
        self.reject("CONTRIBUTING.md", self.guides["CONTRIBUTING.md"] + "\n```sh\n", "unclosed")


if __name__ == "__main__":
    unittest.main()
