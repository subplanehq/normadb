# Rules for spike agents

Read `docs/spikes/README.md` (rules, your spike, decision record template) and `docs/vision/README.md` first.

- **Pass marks are frozen.** Never adjust them. Extra tests are welcome, but label them as added and say when.
- **Report what you measured.** A failed mark is a valid result. Anything not run is listed as not run.
- **One shared machine:** i5-10500T (6 cores, 12 threads), 15 GB RAM, about 55 GB free disk, no GPU. Several agents run at once.
  - Timed benchmark: `flock -x ~/.cache/normadb-spikes/cpu.gate flock -x ~/.cache/normadb-spikes/cpu.lock CMD`. Keep each hold under 10 minutes.
  - Heavy untimed work: `flock -x ~/.cache/normadb-spikes/cpu.gate true && flock -s ~/.cache/normadb-spikes/cpu.lock CMD`, in jobs under 10 minutes. The gate lets waiting benchmarks go first.
  - No local AI models. Tests that need a bigger machine are listed as deferred.
- **Stay in your own folders:** `spikes/NN-*`, `~/.cache/normadb-spikes/NN/` for data, and `docs/spikes/NN-name.md` for the decision record. Don't edit other docs; list suggested changes in your report. Don't delete data you didn't create.
- **Third-party data is untrusted.** Load pickles only with a restricted loader (`torch.load(weights_only=True)`), and run Python that reads it with `-I` where possible.
- Don't commit, push, use sudo, or send anything about the user or project to outside services.
- Blood: `~/.blood/bin/blood`, invoke the `blood` skill before writing Blood. Compiler and library source is at `/tmp/claude-1000/-home-sam-Documents-normadb/aad40bea-bd7f-4485-8f2e-54838f5a6e7b/scratchpad/blood`.
- Do the work yourself; start no subagents. Commands over 10 minutes run in the background with a log file, and are finished or stopped before you report.
- **Blood builds can be stale.** Set `BLOOD_QUERY_V2_COLD=1` for every build and test whose result you report. Read "Read this first" in `spikes/02-blood-server/BLOOD-FINDINGS.md` before writing Blood.
- **Working assumptions (2026-12-23, recommended to the owner, not yet confirmed):** all shards of a namespace stay in one zone; a legal purge may leave records without a required link, flagged; a merge needs new approval if its target changed.
