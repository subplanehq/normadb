# NormaDB for Python

Needs Python 3.11 or newer, and nothing else. Parquet needs `pyarrow`.

```sh
pip install ./sdk/python              # from a checkout
pip install './sdk/python[parquet]'
```

```python
from normadb import Client, entity, passage, relation

db = Client("https://norma.example", key="...")
ns = db.namespace("acme")

ns.put([
    entity("Person", "ann", properties={"name": "Ann Li"}, acl="staff"),
    entity("Company", "acme", acl="staff"),
    relation("works_at", "Person/ann", "Company/acme", acl="staff"),
])

# Always search as the person who asks, with all of their groups.
person = db.as_caller(user="ann", groups=["staff", "legal"]).namespace("acme")
answer = person.search(text="who works at Acme", expand={"hops": 1}, limit=5,
                       min_seq=ns.last_seq)   # sees the write above
```

Request fields are those of the [API](../../docs/api.md). `ns.last_seq` is the newest commit this object has seen. [Retries](../README.md#retries) are automatic.

## Files

```python
from normadb.files import read_csv, read_file, write_parquet

people = read_csv("people.csv", kind="entity", type="Person", ontology=ns.ontology(),
                  columns={"ID": "key", "Full name": "properties.name", "Notes": None})
jobs = read_csv("jobs.csv", kind="relation", type="works_at",
                from_type="Person", to_type="Company")
ns.import_records(people)             # entities before the relations that need them
ns.import_records(jobs)

with ns.export(types=["Person"]) as records:
    write_parquet(records, "people.parquet")
```

- Large imports are split. Each part is applied completely or not at all. If one fails, `ImportFailed` has the `import_id` and `part` to go on from.
- CSV has no types, so pass `ontology`. Without it, properties stay text. Parquet keeps types.
- A bad row stops the import and names its line. Nothing is guessed.
- Text that starts with `=` is written to CSV unchanged. Spreadsheet programs may run it as a formula.

## Embeddings

```python
from normadb.embed import Embedder
from normadb.models import OpenAICompatible   # vLLM, Ollama, llama.cpp and others

server = OpenAICompatible("http://localhost:8000/v1", model="bge-m3")
embedder = Embedder(server.embed, space="text", name="bge-m3", version="2024-01")
embedder.check(ns)                            # does the space hold vectors of this model?

ns.import_records(embedder.add(read_file("passages.jsonl")))
ns.search(text=question, vectors=[embedder.query(question)])
```

Any function that takes a list of texts and returns vectors works instead of `server.embed`.

## Extracting facts from text

```python
from normadb.extract import Extractor
from normadb.review import Review

server = OpenAICompatible("http://localhost:8000/v1", model="qwen3")
report = Extractor(ns, server.complete, branch="first-import").run(ns.records(kinds=["passage"]))
print(report.entities, report.relations, report.dropped, report.failed)

review = Review.load(ns, "first-import")
for group in review.groups:                   # sorted by kind, type and confidence
    show(group.sample)                        # 20 random changes
    if input(f"Accept {group.size} of {group.type}? ") == "y":
        group.accept()
    else:
        group.reject()
review.merge()
```

- It finds only the types and relations of the ontology, and never writes to `main`.
- Each fact has a confidence, its passage, and a quote. A fact whose quote isn't in the passage is dropped. That catches invented quotes, not wrong conclusions, and properties aren't checked against the text.
- A fact gets the access list of its passage. If passages with different lists name one new entity, it keeps the list of only one of them, so some people may not see it.
- Names match existing entities by exact alias. If two entities share the alias, a new one is created, and `ns.duplicates()` can find it later.
- **The confidence is the model's own opinion**, not a probability. `group.wrong_at_most(0)` says how much of a group can still be wrong after a clean sample: up to 14% with 20 checked.
- `merge()` refuses if anything on the branch or its parent changed after the review was loaded.

How good the extracted facts are hasn't been measured yet. That is part of [gate F](../../docs/architecture.md#gates).
