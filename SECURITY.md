# Security policy

## Supported versions

Security fixes are applied to the latest published release and the default
branch. Pre-release builds and older releases are not maintained separately.

## Reporting a vulnerability

Do not disclose a suspected vulnerability in a public issue. Use GitHub's
private vulnerability reporting form in the repository's **Security** tab when
it is available. If it is unavailable, contact the maintainer privately through
the contact method on their GitHub profile.

Include:

- the affected version or commit;
- impact and prerequisites;
- a minimal reproduction;
- whether credentials, object contents or local state may be exposed;
- any suggested mitigation.

Do not include live credentials, production object data or an unredacted state
database. Receipt and next steps will be acknowledged as soon as practical.

## Operational security

`s3flow` resolves credentials through the AWS SDK and does not store them in its
configuration or job database. Use short-lived credentials and least-privilege
bucket policies. Release archives must be verified against the published
`SHA256SUMS` before installation.
