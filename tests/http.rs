use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
    Router,
};
use crate_depot::{Action, FsStorage, Registry};
use tower::ServiceExt;

fn app() -> Router {
    let dir = std::env::temp_dir().join(format!("crate-depot-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let auth = |t: Option<&str>, _: Action, _: &str| t == Some("secret");
    Registry::new(FsStorage(dir), auth, "http://localhost", true).router()
}

fn publish_body(name: &str, vers: &str) -> Vec<u8> {
    let meta = format!(r#"{{"name":"{name}","vers":"{vers}","deps":[],"features":{{}}}}"#);
    let mut b = (meta.len() as u32).to_le_bytes().to_vec();
    b.extend(meta.as_bytes());
    b.extend(4u32.to_le_bytes());
    b.extend(b"fake");
    b
}

async fn call(app: &Router, method: Method, uri: &str, token: Option<&str>, body: Vec<u8>) -> (StatusCode, Vec<u8>, Option<String>) {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        req = req.header(header::AUTHORIZATION, t);
    }
    let resp = app.clone().oneshot(req.body(Body::from(body)).unwrap()).await.unwrap();
    let etag = resp.headers().get(header::ETAG).map(|v| v.to_str().unwrap().to_string());
    (resp.status(), to_bytes(resp.into_body(), usize::MAX).await.unwrap().to_vec(), etag)
}

#[tokio::test]
async fn publish_yank_auth_cache() {
    let app = app();
    let put = Method::PUT;
    let new = "/api/v1/crates/new";

    assert_eq!(call(&app, put.clone(), new, None, publish_body("my-lib", "1.0.0")).await.0, StatusCode::UNAUTHORIZED);
    assert_eq!(call(&app, put.clone(), new, Some("wrong"), publish_body("my-lib", "1.0.0")).await.0, StatusCode::FORBIDDEN);
    assert_eq!(call(&app, put.clone(), new, Some("secret"), publish_body("my-lib", "1.0.0")).await.0, StatusCode::OK);
    // same version, and look-alike names, are refused
    assert_eq!(call(&app, put.clone(), new, Some("secret"), publish_body("my-lib", "1.0.0+x")).await.0, StatusCode::CONFLICT);
    assert_eq!(call(&app, put.clone(), new, Some("secret"), publish_body("my_lib", "2.0.0")).await.0, StatusCode::CONFLICT);
    assert_eq!(call(&app, put.clone(), new, Some("secret"), publish_body("My-Lib", "2.0.0")).await.0, StatusCode::CONFLICT);
    assert_eq!(call(&app, put.clone(), new, Some("secret"), publish_body("my-lib", "1.1.0")).await.0, StatusCode::OK);

    // private index: token needed; ETag lets cargo skip unchanged files
    let idx = "/index/my/-l/my-lib";
    assert_eq!(call(&app, Method::GET, idx, None, vec![]).await.0, StatusCode::UNAUTHORIZED);
    let (code, body, etag) = call(&app, Method::GET, idx, Some("secret"), vec![]).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(String::from_utf8(body).unwrap().lines().count(), 2);
    let req = Request::get(idx)
        .header(header::AUTHORIZATION, "secret")
        .header(header::IF_NONE_MATCH, etag.unwrap())
        .body(Body::empty())
        .unwrap();
    assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::NOT_MODIFIED);

    let (code, body, _) = call(&app, Method::GET, "/api/v1/crates/my-lib/1.0.0/download", Some("secret"), vec![]).await;
    assert_eq!((code, body.as_slice()), (StatusCode::OK, b"fake".as_slice()));

    let yank = "/api/v1/crates/my-lib/1.0.0/yank";
    assert_eq!(call(&app, Method::DELETE, yank, Some("secret"), vec![]).await.0, StatusCode::OK);
    let (_, body, _) = call(&app, Method::GET, idx, Some("secret"), vec![]).await;
    assert!(String::from_utf8(body).unwrap().lines().next().unwrap().contains(r#""yanked":true"#));
    // bad names on yank are rejected, not passed to storage (used to panic)
    assert_eq!(call(&app, Method::DELETE, "/api/v1/crates/a%C3%A9b/1.0.0/yank", Some("secret"), vec![]).await.0, StatusCode::NOT_FOUND);
}
