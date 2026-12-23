# NormaDB SDKs

Thin clients for the [HTTP API](../docs/api.md): [Python](python/README.md) and [TypeScript](typescript/README.md). They add no features that the API lacks. The helpers call the customer's own AI model, and the engine never does.

| | Python | TypeScript |
|---|---|---|
| Client with safe retries, import, export | yes | yes |
| Embedding helper | yes | yes |
| CSV and Parquet | yes | no |
| Extraction and review helpers | yes | no |

Run `sdk/check.sh` before merging. Both test suites use the same small fake of the engine, [`python/tests/fake.py`](python/tests/fake.py). **Neither SDK has run against the real engine yet**, and neither is published to a package registry.

## Retries

Both clients follow the same rules:

- A change gets a random `request_id`. Every attempt sends the same bytes, and the engine applies them at most once.
- They repeat a request if the connection broke, or if the error says `"retry": "same"`. They wait as long as `Retry-After` says, or else 100 ms, doubling up to 5 s. They stop after 6 attempts or 60 s.
- If a change still fails, the error says whether it may have been applied: `outcome_unknown` in Python, `outcomeUnknown` in TypeScript. Repeat it with the error's request ID and the same content.
- **`base_too_old` is never repeated for you.** It means the data behind the write was read long ago, and may contain records that were purged since. Read it again, and then send a new write.
- After a restart of a node, a long group list is registered again without an error.
