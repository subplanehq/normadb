<!--
  See CONTRIBUTING.md and .github/GOVERNANCE.md. A substantive pull request
  needs an accepted issue. Title: `type(scope)!: description`; the `PR Title`
  check refuses anything else.

  Write prose, one short paragraph per question, for the reviewer now and for
  whoever follows the commit back here in a year. No headings or checkboxes.

  1. What was wrong or missing, and what it cost. Open with `Closes #N`. A
     trivial change (typo, docs, dependency bump, one-line CI) deletes the
     `Closes #` line. A feature: what could not be done. A fix: what failed,
     on which input. A refactor: what made the next change hard.
  2. What changes, where, and the one guard that keeps it correct.
  3. How you know: the test that fails without the change, the property or
     conformance vector that pins it, a measurement with its protocol, or the
     command that now behaves as described.
  4. "For review:" the decision to challenge and the input that would expose
     it. Say whether an on-disk format, a canonical schema, the HTTP API,
     Domain Pack schema or `conformance/vectors/golden_*.json` changes, and
     which version was bumped. Say whether the change is G3-relevant (arithmetic, analyzers,
     canonical encoding, sidecars, builder, committer, query) and the result
     of `just g3`. Note any additional local checks you ran (`normadb-bench`,
     `just ci-local`, `just s3-live`), or why a check could not run. Skip only
     when there is nothing.
-->

Closes #
