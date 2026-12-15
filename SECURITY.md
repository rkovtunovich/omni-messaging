# Security and support

If you suspect a vulnerability, report it privately, even if you are unsure of the impact. Keep details out of issues, pull requests, discussions and CI logs.

## Report privately

- **Public repository.** Sign in to GitHub and open this project's **Security and quality** tab. If **Report a vulnerability** is available, select it to open the private form. Check the repository owner and name before submitting. See [GitHub's reporting instructions](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/report-privately).
- **Invited preview users.** Contact the maintainer through the private channel used to grant access. If you lost access to that channel, ask the person who invited you to reconnect you privately.
- **No private route available.** Keep the details private until you can reach the maintainer securely. Do not open a public issue as a fallback.

Coordinate disclosure with the maintainer before sharing findings or a fix more widely.

## What to include

- The affected checkout revision or package build and the component involved.
- The expected behavior, what happened instead and who could be affected.
- The smallest reproduction you can give using synthetic messages, local resources and placeholder settings.
- Any safe mitigation you have tested and a private way to reach you.

Remove secrets, connection strings, message contents, personal information and private infrastructure identifiers from supporting material. If a credential was exposed, revoke or rotate it through its owner and describe the exposure without sending the value.

## Support

The repository owner (`rkovtunovich`) handles security triage and support for the current source preview on `main`. Support is best effort. There is no guaranteed response or fix time.

For non-security bugs and feature requests, use GitHub Issues. See [troubleshooting](docs/troubleshooting.md) and [how to open an issue](CONTRIBUTING.md#bugs-and-feature-requests). If a problem could expose data or bypass a security check, use the private route above.
