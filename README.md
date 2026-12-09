# crate-depot

A small Cargo alternative registry that works with stock `cargo`: sparse index, publish, yank/unyank and download.
You can run it as a server, or embed it in your own axum app as a library.

## Run

```bash
DEPOT_TOKENS=tok1,tok2 DEPOT_URL=https://crates.example.com cargo run --release
```

| Env var | Default | Meaning |
|---|---|---|
| `DEPOT_ADDR` | `127.0.0.1:8080` | listen address |
| `DEPOT_URL` | `http://$DEPOT_ADDR` | public base URL |
| `DEPOT_DATA` | `./depot-data` | storage directory |
| `DEPOT_TOKENS` | (empty) | comma-separated tokens allowed to publish/yank |
| `DEPOT_AUTH_REQUIRED` | `false` | `true` = token also needed to read (private registry) |

## Use from cargo

`~/.cargo/config.toml`:

```toml
[registries.depot]
index = "sparse+https://crates.example.com/index/"
credential-provider = "cargo:token"
```

```bash
cargo login --registry depot tok1
```

```bash
cargo publish --registry depot
```

Then depend on a crate with `foo = { version = "1", registry = "depot" }`.

## Embed / extend

```rust
use crate_depot::{Action, FsStorage, Registry};

let auth = |token: Option<&str>, action: Action, krate: &str| {
    // check your DB, SSO, crate ownership, ...
    token == Some("secret")
};
let registry = Registry::new(FsStorage("/var/depot".into()), auth, "https://example.com/registry", false);
let app = axum::Router::new().nest("/registry", registry.router());
```

- **Storage**: implement `Storage` (`get`/`put` of bytes by key) for S3, a database, etc.
- **Auth**: implement `Auth`, or pass a closure. It gets the token, the action (`Read`/`Publish`/`Yank`) and the crate name.

## Limits

- Index writes are serialized within one process. If you run several instances on shared storage, you need a lock in your storage layer.
- There is no web UI, no search API (`cargo search`), no owners API and no `cargo login` web flow.
- Uploads are capped at 10 MiB.
