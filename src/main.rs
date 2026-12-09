use crate_depot::{FsStorage, Registry};
use std::{collections::HashSet, env, net::SocketAddr};

#[tokio::main]
async fn main() {
    let var = |k: &str, d: &str| env::var(k).unwrap_or_else(|_| d.to_string());
    let addr = var("DEPOT_ADDR", "127.0.0.1:8080");
    let url = env::var("DEPOT_URL").unwrap_or_else(|_| {
        // a 0.0.0.0 or LAN bind address is not a URL other machines can download from
        if !addr.parse::<SocketAddr>().is_ok_and(|a| a.ip().is_loopback()) {
            eprintln!("error: set DEPOT_URL to the public URL when DEPOT_ADDR is not localhost");
            std::process::exit(1);
        }
        format!("http://{addr}")
    });
    let data = var("DEPOT_DATA", "./depot-data");
    let auth_required = var("DEPOT_AUTH_REQUIRED", "false") == "true";
    let tokens: HashSet<String> = var("DEPOT_TOKENS", "")
        .split(',')
        .filter(|t| !t.is_empty())
        .map(String::from)
        .collect();
    if tokens.is_empty() {
        eprintln!("warning: DEPOT_TOKENS is empty, nobody can publish");
    }

    let auth = move |t: Option<&str>, _, _: &str| t.is_some_and(|t| tokens.contains(t));
    let app = Registry::new(FsStorage(data.into()), auth, &url, auth_required).router();
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    eprintln!("crate-depot on {addr}, index: sparse+{url}/index/");
    axum::serve(listener, app).await.expect("server");
}
