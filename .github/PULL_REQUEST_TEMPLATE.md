<!--
  See CONTRIBUTING.md and GOVERNANCE.md. A substantive pull request needs an
  accepted issue. Title: `type(scope)!: description`; the `PR Title` check
  refuses anything else.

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
     it. Say whether an on-disk format, a canonical schema, the spec, the HTTP
     API or `conformance/vectors/golden_*.json` changes, and which version was
     bumped. Say whether the change is G3-relevant (arithmetic, analyzers,
     canonical encoding, sidecars, builder, committer, query) and the result
     of `just g3`. List the gates CI does not run that you ran (`just miri`,
     `just msrv`, live S3, `normadb-bench`) and their results, or why one
     could not run. Skip only when there is nothing.
-->

Closes #
