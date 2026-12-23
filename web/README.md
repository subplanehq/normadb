# Web interface

People use it to search and explore the graph, see why a result was found, and review and merge branches ([architecture, section 19](../docs/architecture.md#19-around-the-engine)). It never edits records or the ontology. It uses only the [public API](../docs/api.md), with the rights and groups of the person who is signed in.

- `dist/` is what ships: plain files without a build step. The engine serves them under `/ui/` with `Content-Security-Policy: default-src 'self'`, so there are no inline scripts or styles and no outside requests.
- `mock/` is a sample API with made-up records. It refuses request fields that `docs/api.md` doesn't list.
- `test/` runs the interface in Chromium against that sample API.

```sh
node web/mock/server.js 8080            # then open http://127.0.0.1:8080/ui/
node --test web/test/ui.test.js         # needs Playwright with Chromium
```

Run the tests before merging a change here: `tools/check.sh` covers only the Blood packages.

**Rejecting a group of extracted facts** doesn't change the branch, because the API has no request for that yet. The interface blocks the merge until those facts are removed from the branch and it is reviewed again.
