# Governance

How change enters NormaDB: who decides, what a change needs before code lands,
and what review and CI enforce. The practical how-to is in
[CONTRIBUTING.md](../CONTRIBUTING.md).

## Roles

NormaDB has a single maintainer, who triages issues, accepts or declines
proposals, reviews and merges pull requests, and sets direction. Everyone
else is a contributor. Branch protection and CI apply to the maintainer too.

## One channel in

Issues are the only inbound channel: the bug form for broken behaviour, the
feature or design proposal form for new capabilities and changes to intended
behaviour, formats or architecture. Security reports go privately through
[SECURITY.md](SECURITY.md), never as a public issue.

## Change sizes

- **Trivial.** Typo, wording, doc fix, dependency bump, one-line CI tweak.
  Open a pull request directly.
- **Substantive.** Anything else. Path: issue, then the maintainer accepts
  it, then a pull request that links it.
- **Format or contract.** Anything that changes an on-disk format, a canonical
  schema, a sidecar layout, a hash, query results, the HTTP API or the Domain
  Pack schema. Path: issue, acceptance, then one pull request carrying the code
  and any matching doc update. A format change also bumps its version field in
  code ([docs/semantics.md](../docs/semantics.md#5-compatibility--versioning)),
  and only then may golden vectors be re-blessed.

If you cannot tell which size a change is, pick the larger one.

## Pull requests

A **draft** pull request is work shared for visibility: nobody is expected to
review it, gates need not be green, and no issue is required. A **ready**
pull request asks for review and must:

- link its accepted issue with `Closes #N`, or be trivial;
- have a title in the `type(scope)!: description` form that `PR Title`
  accepts;
- have a description that answers the four questions of the pull request
  template, including the gates CI does not run and their results;
- be green on `CI Gate`, and pass `just check` locally plus any further
  gates listed in [CONTRIBUTING.md](../CONTRIBUTING.md#gates) for what it
  touches.

Merges into `main` are squash merges with linear history. Review and merge
are maintainer decisions.

## Enforcement

A pull request that skips this process is closed with a link to this
document. That is about process, not the merit of the idea.

## Conduct

See [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## Changing this document

Governance changes the same way code does: an issue, then a pull request
reviewed by the maintainer.
