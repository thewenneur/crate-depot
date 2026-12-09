//! crate-depot: a small, embeddable Cargo alternative registry (sparse index protocol).
//!
//! Extend it by implementing [`Storage`] (where bytes live) and [`Auth`] (who may do what);
//! integrate it by nesting [`Registry::router`] into any axum app.

use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, put},
    Json, Router,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{future::Future, io, path::PathBuf, sync::Arc};
use tokio::{io::AsyncWriteExt, sync::Mutex};

/// Key/value blob store. Keys look like `index/se/rd/serde`, `crates/serde/serde-1.0.0.crate` or `names/serde`.
pub trait Storage: Send + Sync + 'static {
    fn get(&self, key: &str) -> impl Future<Output = io::Result<Option<Vec<u8>>>> + Send;
    fn put(&self, key: &str, data: Vec<u8>) -> impl Future<Output = io::Result<()>> + Send;
}

/// What a request wants to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Read,
    Publish,
    Yank,
}

/// Decides access. `token` is the raw `Authorization` header; `krate` is the crate name.
pub trait Auth: Send + Sync + 'static {
    fn allow(&self, token: Option<&str>, action: Action, krate: &str) -> bool;
}

impl<F: Fn(Option<&str>, Action, &str) -> bool + Send + Sync + 'static> Auth for F {
    fn allow(&self, token: Option<&str>, action: Action, krate: &str) -> bool {
        self(token, action, krate)
    }
}

/// Stores blobs as files under a root directory.
pub struct FsStorage(pub PathBuf);

impl FsStorage {
    fn path(&self, key: &str) -> io::Result<PathBuf> {
        if key.split('/').any(|s| s.is_empty() || s == "." || s == "..") {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "bad key"));
        }
        Ok(self.0.join(key))
    }
}

impl Storage for FsStorage {
    async fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        match tokio::fs::read(self.path(key)?).await {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
    async fn put(&self, key: &str, data: Vec<u8>) -> io::Result<()> {
        let path = self.path(key)?;
        tokio::fs::create_dir_all(path.parent().unwrap()).await?;
        // write-then-rename so a crash never leaves a half-written index file
        let tmp = path.with_extension("tmp~");
        let mut f = tokio::fs::File::create(&tmp).await?;
        f.write_all(&data).await?;
        f.sync_all().await?; // without it a power cut can leave an empty file after the rename
        tokio::fs::rename(tmp, path).await
    }
}

pub struct Registry<S, A> {
    pub storage: S,
    pub auth: A,
    /// Public URL where the router is served, e.g. `https://crates.example.com`.
    pub base_url: String,
    /// Require a token for index reads and downloads too (private registry).
    pub auth_required: bool,
    // shortcut: serializes index writes in-process only; use a storage-level lock/CAS when running several instances.
    write_lock: Mutex<()>,
}

const MAX_UPLOAD: usize = 10 * 1024 * 1024;

type Shared<S, A> = State<Arc<Registry<S, A>>>;

impl<S: Storage, A: Auth> Registry<S, A> {
    pub fn new(storage: S, auth: A, base_url: impl Into<String>, auth_required: bool) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        Registry { storage, auth, base_url, auth_required, write_lock: Mutex::new(()) }
    }

    /// Routes: `/index/...` (sparse index, use `sparse+{base_url}/index/` in cargo) and `/api/v1/...`.
    pub fn router(self) -> Router {
        Router::new()
            .route("/index/config.json", get(config::<S, A>))
            .route("/index/{*path}", get(index::<S, A>))
            .route("/api/v1/crates/new", put(publish::<S, A>))
            .route("/api/v1/crates/{name}/{version}/yank", delete(yank::<S, A>))
            .route("/api/v1/crates/{name}/{version}/unyank", put(unyank::<S, A>))
            .route("/api/v1/crates/{name}/{version}/download", get(download::<S, A>))
            .layer(DefaultBodyLimit::max(MAX_UPLOAD))
            .with_state(Arc::new(self))
    }

    fn check(&self, h: &HeaderMap, action: Action, krate: &str) -> Result<(), Response> {
        if action == Action::Read && !self.auth_required {
            return Ok(());
        }
        let token = h.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
        match (token, self.auth.allow(token, action, krate)) {
            (_, true) => Ok(()),
            (None, false) => Err(err(StatusCode::UNAUTHORIZED, "token required, run `cargo login`")),
            (Some(_), false) => Err(err(StatusCode::FORBIDDEN, "not authorized")),
        }
    }

    async fn set_yanked(&self, h: HeaderMap, name: &str, vers: &str, yanked: bool) -> Response {
        if !valid_name(name) {
            return err(StatusCode::NOT_FOUND, "crate not found");
        }
        if let Err(r) = self.check(&h, Action::Yank, name) {
            return r;
        }
        let _g = self.write_lock.lock().await;
        let key = format!("index/{}", index_path(name));
        let mut lines = match self.read_index(&key).await {
            Ok(Some(l)) => l,
            Ok(None) => return err(StatusCode::NOT_FOUND, "crate not found"),
            Err(resp) => return resp,
        };
        let Some(entry) = lines.iter_mut().find(|l| l["vers"] == vers) else {
            return err(StatusCode::NOT_FOUND, "version not found");
        };
        entry["yanked"] = yanked.into();
        if let Err(e) = self.write_index(&key, &lines).await {
            return internal(e);
        }
        Json(json!({"ok": true})).into_response()
    }

    async fn read_index(&self, key: &str) -> Result<Option<Vec<Value>>, Response> {
        let Some(bytes) = self.storage.get(key).await.map_err(internal)? else {
            return Ok(None);
        };
        let lines = String::from_utf8_lossy(&bytes)
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()
            .map_err(|e| internal(io::Error::other(e)))?;
        Ok(Some(lines))
    }

    async fn write_index(&self, key: &str, lines: &[Value]) -> io::Result<()> {
        let mut out = String::new();
        for l in lines {
            out.push_str(&l.to_string());
            out.push('\n');
        }
        self.storage.put(key, out.into_bytes()).await
    }
}

/// Sparse index file path for a crate name, per the Cargo registry spec.
pub fn index_path(name: &str) -> String {
    let n = name.to_ascii_lowercase();
    match n.len() {
        1 => format!("1/{n}"),
        2 => format!("2/{n}"),
        3 => format!("3/{}/{n}", &n[..1]),
        _ => format!("{}/{}/{n}", &n[..2], &n[2..4]),
    }
}

fn valid_name(n: &str) -> bool {
    n.len() <= 64
        && n.starts_with(|c: char| c.is_ascii_alphabetic())
        && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn valid_version(v: &str) -> bool {
    !v.is_empty()
        && v.len() <= 64
        && v.chars().all(|c| c.is_ascii_alphanumeric() || ".+-".contains(c))
        && !v.contains("..")
}

fn err(code: StatusCode, msg: &str) -> Response {
    (code, Json(json!({"errors": [{"detail": msg}]}))).into_response()
}

fn internal(e: io::Error) -> Response {
    eprintln!("crate-depot: storage error: {e}");
    err(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
}

fn sha256_hex(b: &[u8]) -> String {
    Sha256::digest(b).iter().map(|b| format!("{b:02x}")).collect()
}

fn crate_key(name: &str, vers: &str) -> String {
    let n = name.to_ascii_lowercase();
    format!("crates/{n}/{n}-{vers}.crate")
}

async fn config<S: Storage, A: Auth>(State(r): Shared<S, A>) -> Response {
    let mut c = json!({"dl": format!("{}/api/v1/crates", r.base_url), "api": r.base_url});
    if r.auth_required {
        c["auth-required"] = true.into();
    }
    Json(c).into_response()
}

async fn index<S: Storage, A: Auth>(State(r): Shared<S, A>, Path(path): Path<String>, h: HeaderMap) -> Response {
    let name = path.rsplit('/').next().unwrap_or_default();
    if !valid_name(name) || path != index_path(name) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if let Err(resp) = r.check(&h, Action::Read, name) {
        return resp;
    }
    match r.storage.get(&format!("index/{path}")).await {
        Ok(Some(b)) => {
            let etag = format!("\"{}\"", sha256_hex(&b));
            let fresh = h.get(header::IF_NONE_MATCH).is_some_and(|v| v.as_bytes() == etag.as_bytes());
            let code = if fresh { StatusCode::NOT_MODIFIED } else { StatusCode::OK };
            (code, [(header::ETAG, etag)], if fresh { vec![] } else { b }).into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => internal(e),
    }
}

async fn download<S: Storage, A: Auth>(
    State(r): Shared<S, A>,
    Path((name, vers)): Path<(String, String)>,
    h: HeaderMap,
) -> Response {
    if !valid_name(&name) || !valid_version(&vers) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if let Err(resp) = r.check(&h, Action::Read, &name) {
        return resp;
    }
    match r.storage.get(&crate_key(&name, &vers)).await {
        Ok(Some(b)) => ([(header::CONTENT_TYPE, "application/x-tar")], b).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => internal(e),
    }
}

async fn yank<S: Storage, A: Auth>(State(r): Shared<S, A>, Path((n, v)): Path<(String, String)>, h: HeaderMap) -> Response {
    r.set_yanked(h, &n, &v, true).await
}

async fn unyank<S: Storage, A: Auth>(State(r): Shared<S, A>, Path((n, v)): Path<(String, String)>, h: HeaderMap) -> Response {
    r.set_yanked(h, &n, &v, false).await
}

/// Splits cargo's publish body: u32 LE json length, json, u32 LE crate length, crate bytes.
fn parse_publish(body: &[u8]) -> Option<(Value, &[u8])> {
    fn take(b: &[u8]) -> Option<(&[u8], &[u8])> {
        let len = u32::from_le_bytes(b.get(..4)?.try_into().ok()?) as usize;
        let rest = &b[4..];
        Some((rest.get(..len)?, &rest[len..]))
    }
    let (meta, rest) = take(body)?;
    let (krate, _) = take(rest)?;
    Some((serde_json::from_slice(meta).ok()?, krate))
}

/// Converts publish metadata into an index line.
fn index_entry(meta: &Value, cksum: String) -> Value {
    let deps: Vec<Value> = meta["deps"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|d| {
            let (name, package) = match d["explicit_name_in_toml"].as_str() {
                Some(alias) => (json!(alias), d["name"].clone()),
                None => (d["name"].clone(), Value::Null),
            };
            json!({
                "name": name,
                "req": d["version_req"],
                "features": d["features"],
                "optional": d["optional"],
                "default_features": d["default_features"],
                "target": d["target"],
                "kind": d["kind"],
                "registry": d["registry"],
                "package": package,
            })
        })
        .collect();
    // shortcut: all features go in "features" (fine for cargo >= 1.60); split dep:/?/ ones into "features2" for older cargo.
    json!({
        "name": meta["name"],
        "vers": meta["vers"],
        "deps": deps,
        "cksum": cksum,
        "features": meta["features"],
        "yanked": false,
        "links": meta["links"],
        "rust_version": meta["rust_version"],
        "v": 2,
    })
}

async fn publish<S: Storage, A: Auth>(State(r): Shared<S, A>, h: HeaderMap, body: Bytes) -> Response {
    let Some((meta, krate)) = parse_publish(&body) else {
        return err(StatusCode::BAD_REQUEST, "malformed publish body");
    };
    let (Some(name), Some(vers)) = (meta["name"].as_str(), meta["vers"].as_str()) else {
        return err(StatusCode::BAD_REQUEST, "missing name or version");
    };
    if !valid_name(name) || !valid_version(vers) {
        return err(StatusCode::BAD_REQUEST, "invalid crate name or version");
    }
    if let Err(resp) = r.check(&h, Action::Publish, name) {
        return resp;
    }

    let _g = r.write_lock.lock().await;
    let key = format!("index/{}", index_path(name));
    let mut lines = match r.read_index(&key).await {
        Ok(l) => l.unwrap_or_default(),
        Err(resp) => return resp,
    };
    // semver build metadata doesn't make a distinct version
    let base = |v: &str| v.split('+').next().unwrap_or(v).to_string();
    if lines.iter().any(|l| l["vers"].as_str().map(base) == Some(base(vers))) {
        return err(StatusCode::CONFLICT, &format!("{name}@{vers} already exists"));
    }
    // one owner per name, ignoring case and `-` vs `_` (they mean the same crate in Rust code)
    let marker = format!("names/{}", name.to_ascii_lowercase().replace('_', "-"));
    match r.storage.get(&marker).await {
        Ok(Some(existing)) if existing != name.as_bytes() => {
            let existing = String::from_utf8_lossy(&existing);
            return err(StatusCode::CONFLICT, &format!("crate is already published as `{existing}`"));
        }
        Ok(Some(_)) => {}
        Ok(None) => {
            if let Err(e) = r.storage.put(&marker, name.as_bytes().to_vec()).await {
                return internal(e);
            }
        }
        Err(e) => return internal(e),
    }

    let cksum = sha256_hex(krate);
    // crate file first: an index entry must never point at a missing file
    if let Err(e) = r.storage.put(&crate_key(name, vers), krate.to_vec()).await {
        return internal(e);
    }
    lines.push(index_entry(&meta, cksum));
    if let Err(e) = r.write_index(&key, &lines).await {
        return internal(e);
    }
    Json(json!({"warnings": {"invalid_categories": [], "invalid_badges": [], "other": []}})).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths() {
        assert_eq!(index_path("a"), "1/a");
        assert_eq!(index_path("ab"), "2/ab");
        assert_eq!(index_path("abc"), "3/a/abc");
        assert_eq!(index_path("Serde"), "se/rd/serde");
    }

    #[test]
    fn validation() {
        assert!(valid_name("my-crate_2"));
        assert!(!valid_name("../etc") && !valid_name("1abc") && !valid_name(""));
        assert!(valid_version("1.0.0-beta.1+build"));
        assert!(!valid_version("1/../x") && !valid_version(".."));
    }

    #[test]
    fn publish_body() {
        let meta = br#"{"name":"x","vers":"1.0.0","deps":[{"name":"foo","version_req":"^1","explicit_name_in_toml":"bar"}]}"#;
        let mut body = (meta.len() as u32).to_le_bytes().to_vec();
        body.extend(meta);
        body.extend(3u32.to_le_bytes());
        body.extend(b"abc");
        let (m, k) = parse_publish(&body).unwrap();
        assert_eq!(k, b"abc");
        let e = index_entry(&m, "ck".into());
        assert_eq!(e["deps"][0]["name"], "bar");
        assert_eq!(e["deps"][0]["package"], "foo");
        assert_eq!(e["deps"][0]["req"], "^1");
        assert!(parse_publish(&body[..10]).is_none());
    }
}
