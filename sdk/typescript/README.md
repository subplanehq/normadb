# NormaDB for TypeScript

For Node 22.18 or newer and for browsers. No dependencies.

```sh
cd sdk/typescript && npm install && npm run build    # from a checkout
```

```ts
import { Client, entity, relation } from "normadb";

const db = new Client("https://norma.example", { key });
const ns = db.namespace("acme");

await ns.put([
  entity("Person", "ann", { properties: { name: "Ann Li" }, acl: "staff" }),
  entity("Company", "acme", { acl: "staff" }),
  relation("works_at", "Person/ann", "Company/acme", { acl: "staff" }),
]);

// Always search as the person who asks, with all of their groups.
const person = db.asCaller({ user: "ann", groups: ["staff", "legal"] }).namespace("acme");
const { results } = await person.search({
  text: "who works at Acme", expand: { hops: 1 }, limit: 5, min_seq: ns.lastSeq,
});

for await (const record of ns.export({ types: ["Person"] })) console.log(record.id);
```

- Request fields are those of the [API](../../docs/api.md), and all of them are typed. `Record` there is `NormaRecord` here.
- [Retries](../README.md#retries) are automatic. Every call takes a `signal` to stop it. **Stopping a write doesn't undo it**, because it may already have been applied.
- **Never put a key into a web page.** In a browser, leave `key` out and let the proxy sign people in.

## Embeddings

```ts
import { Embedder, openAICompatible } from "normadb";

const embedder = new Embedder(
  openAICompatible("http://localhost:8000/v1", { model: "bge-m3" }),
  { space: "text", name: "bge-m3", version: "2024-01" },
);
await embedder.check(ns); // does the space hold vectors of this model?
await ns.importRecords(embedder.add(records));
await ns.search({ text, vectors: [await embedder.query(text)] });
```

CSV, Parquet and the extraction helper are in the [Python SDK](../python/README.md).
