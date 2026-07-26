# Security policy

## Project status

`s3flow` is an experimental pet project. No release is currently supported for
production use, and the project has no security-response SLA.

The repository includes security-oriented design work and automated scanning,
but this must not be interpreted as a security certification. Use only
disposable test data and least-privilege credentials.

## Reporting a vulnerability

Please avoid publishing an exploitable issue before the maintainer has had a
reasonable opportunity to investigate it. Use GitHub private vulnerability
reporting when it is available. Otherwise, contact the maintainer privately
through the contact method on their GitHub profile.

Include:

- the affected commit or release;
- impact and prerequisites;
- a minimal reproduction;
- whether credentials, object contents or local state may be exposed;
- a suggested mitigation, if known.

Do not include live credentials, sensitive object data or an unredacted state
database.

## Known security-relevant limitations

- persisted jobs are not bound to an S3 endpoint, region or account identity;
- resuming with a different AWS environment can target a different backend;
- paths and keys with leading or trailing whitespace can be normalized;
- a concurrent local writer can race the final download rename;
- permissions of an existing state directory are not currently enforced;
- the metrics server has no authentication or TLS;
- logs and state records may contain operationally sensitive local paths and
  error details.

These are tracked as pre-production hardening work, not accepted production
risks.

## Safer evaluation

- use a disposable bucket or a tightly restricted test prefix;
- use short-lived credentials with no production access;
- keep endpoint, region and credentials unchanged while a job exists;
- create `S3FLOW_STATE_DIR` as a dedicated mode-`0700` directory;
- do not download over valuable or concurrently modified files;
- bind metrics to loopback unless host-level access controls are in place;
- prefer HTTPS for every non-local S3-compatible endpoint.
