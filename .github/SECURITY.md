# Security Policy

Do not report security issues through public issues or pull requests.

## Reporting a vulnerability

Report privately through GitHub: open the repository's **Security** tab and
choose **Report a vulnerability**. Only the reporter and the maintainers can
see the report.

Include:

- the affected commit or release;
- the component (`normad`, an engine crate, or an SDK) and the storage
  backend (`file://`, `s3://`, MinIO or another S3-compatible store);
- the impact: for example an ACL label or lifecycle state bypassed, a token
  or credential exposed, a cutoff or `as_of` that leaks later facts, a
  manifest fence that can be broken, or a crash reachable from a request;
- reproduction steps, ideally a request JSON or SDK snippet;
- any proposed mitigation.

Leave real tokens, credentials and personal data out of the report, and redact
them from logs you attach.

## What to expect

- Acknowledgement within 3 business days.
- An initial assessment, saying whether the report is accepted and how severe
  it is, within 10 business days.
- Public disclosure through a GitHub security advisory once a fix is on
  `main`, or 90 days after the report, whichever comes first. A different date
  can be agreed with the reporter when a fix needs longer.

The advisory credits the reporter unless they ask not to be named.

## Supported versions

NormaDB is pre-1.0. Security fixes land on `main` and ship in the next
release. Older releases do not receive backports.

## Scope

In scope: the engine crates under `crates/`, the `normad` server binary, the
conformance suite, and the Rust, Python and TypeScript SDKs under `sdk/`.

Out of scope: the configuration of services a deployment relies on, such as
bucket policies and encryption, the identity provider that issues OIDC tokens,
and the TLS-terminating proxy in front of `normad`.
