# Running the server

You need an S3-compatible store with one bucket for NormaDB, without versioning and without Object Lock.

    blood build --release engine/app -o normadb
    ./normadb new-key                      # prints a key and its digest
    export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…
    ./normadb check norma.toml             # checks the configuration and the store
    ./normadb run norma.toml               # the engine and its worker, until SIGTERM

`norma.toml`:

    listen = "127.0.0.1:8080"
    node = "node-1"                        # a name that no other node has
    data = "/var/lib/normadb"              # a directory that only this node uses

    [bucket]
    endpoint = "http://127.0.0.1:9000"
    name = "norma"

    [[key]]
    name = "app"
    digest = "…"                           # from `normadb new-key`
    rights = ["read", "write", "admin"]    # `admin` creates namespaces
    all_namespaces = true

For development, `development = true` in place of the `[[key]]` block needs no key. It only works on a loopback address. `GET /v1/ready` answers 200 once the server takes requests. [api.md](api.md) describes the API.

## The store

The store must keep a confirmed upload through a power cut. We cut the power of a simulated disk after 200 confirmed uploads:

| Store | Kept |
|---|---|
| RustFS 1.1.0, default settings | 200 |
| SeaweedFS 4.59, default settings | **0** |
| SeaweedFS 4.59, with `fsync` | 200 |

So **SeaweedFS needs `fsync` for the bucket**. NormaDB can't see this setting and can't warn about it. Run this once in `weed shell`:

    fs.configure -locationPrefix=/buckets/norma -fsync -apply
