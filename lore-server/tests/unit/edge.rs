// SPDX-License-Identifier: MIT
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::body::Bytes;
use axum::body::to_bytes;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::any;
use http::HeaderMap;
use http::Method;
use http::Request;
use http::StatusCode;
use http::Uri;
use lore_server::edge::router;
use serde_json::Value;
use serde_json::json;
use tower::ServiceExt;

const REPO: &str = "11111111-1111-1111-1111-111111111111";

fn request(path: &str, repo: &str, body: Value) -> Request<Body> {
    Request::post(path)
        .header(
            "content-type",
            if path.starts_with("/edge/") {
                "application/json"
            } else {
                "application/grpc-web+proto"
            },
        )
        .header("x-lore-actor", "writer")
        .header("x-lore-repo", repo)
        .header("x-lore-call", "temporary")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn repository_mismatch() {
    let app = router(REPO.into(), "http://127.0.0.1:1".into()).unwrap();
    let req = request(
        "/edge/begin",
        "foreign",
        json!({"id":"one","path":"a","parts":1}),
    );
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    for name in ["lore-partition-bin", "urc-repository-id-bin"] {
        let mut req = request("/edge/list", REPO, json!({"ref":"main"}));
        req.headers_mut()
            .insert(name, "AAAAAAAAAAAAAAAAAAAAAA==".parse().unwrap());
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    let mut req = request(
        "/lore.repository.v1.RepositoryService/RepositoryGet",
        REPO,
        json!({}),
    );
    *req.body_mut() = Body::from(vec![0, 0, 0, 0, 3, 18, 1, b'x']);
    assert_eq!(
        app.oneshot(req).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn denies_copy_and_admin() {
    let app = router(REPO.into(), "http://127.0.0.1:1".into()).unwrap();
    for path in [
        "/lore.storage.v1.StorageService/Copy",
        "/lore.repository.v1.RepositoryService/RepositoryDelete",
        "/lore.admin.v1.AdminService/Shutdown",
    ] {
        assert_eq!(
            app.clone()
                .oneshot(request(path, REPO, json!({})))
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
    }
}

#[derive(Default)]
struct Data {
    state: HashMap<String, Value>,
    blobs: HashMap<String, Bytes>,
    keys: Vec<String>,
}

fn sha(bytes: &[u8]) -> String {
    hex::encode(ring::digest::digest(&ring::digest::SHA256, bytes))
}

async fn store(
    State(data): State<Arc<Mutex<Data>>>,
    method: Method,
    uri: Uri,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    if h.get("x-lore-call").and_then(|v| v.to_str().ok()) != Some("temporary") {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut db = data.lock().unwrap();
    if uri.path() == "/blobs" {
        assert!(body.len() <= 8 << 20 && !body.is_empty());
        let digest = sha(&body);
        db.blobs.insert(digest.clone(), body);
        return Json(json!({"sha256":digest})).into_response();
    }
    if let Some(key) = uri.path().strip_prefix("/blobs/") {
        return db.blobs.get(key).unwrap().clone().into_response();
    }
    let key = uri.path().strip_prefix("/state/").unwrap();
    assert!(key.starts_with("file:") || key.starts_with("state:"));
    assert!(
        key.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b":_-".contains(&b))
    );
    let current = db.state.get(key).cloned().unwrap_or_default();
    if method == Method::GET {
        return Json(current).into_response();
    }
    assert!(body.len() <= 100_000);
    let change: Value = serde_json::from_slice(&body).unwrap();
    if current != change["expected"] {
        return StatusCode::CONFLICT.into_response();
    }
    db.keys.push(key.into());
    if change["value"].is_null() {
        db.state.remove(key);
    } else {
        db.state.insert(key.into(), change["value"].clone());
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn fixture() -> (String, Arc<Mutex<Data>>) {
    let data = Arc::new(Mutex::new(Data::default()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/{*path}", any(store))
        .with_state(data.clone());
    // Drop the mock store with the test runtime. It has no Lore execution context.
    #[allow(clippy::disallowed_methods)]
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, data)
}

async fn post(app: &Router, op: &str, body: Value) -> Value {
    let res = app
        .clone()
        .oneshot(request(&format!("/edge/{op}"), REPO, body))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK, "{op}");
    serde_json::from_slice(&to_bytes(res.into_body(), 1 << 20).await.unwrap()).unwrap()
}

#[tokio::test]
async fn call_header_reaches_store() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    assert_eq!(
        app.clone()
            .oneshot(Request::get("/ready").body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    post(&app, "begin", json!({"id":"one","path":"a","parts":1})).await;
    assert_eq!(data.lock().unwrap().state.len(), 1);
    let req = request(
        "/edge/begin",
        REPO,
        json!({"id":"one","path":"b","parts":1}),
    );
    assert_eq!(
        app.oneshot(req).await.unwrap().status(),
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn finish_publishes_leaves_before_summary_and_survives_restart() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url.clone()).unwrap();
    let bytes = Bytes::from(vec![b'a'; 300_000]);
    let digest = sha(&bytes);
    let hash = blake3::hash(&bytes).to_hex().to_string();
    data.lock().unwrap().blobs.insert(digest.clone(), bytes);
    post(
        &app,
        "begin",
        json!({"id":"one","path":"dir/a.drawio","parts":1}),
    )
    .await;
    post(
        &app,
        "putPart",
        json!({"id":"one","seq":0,"size":300000,"hash":hash,"sha256":digest}),
    )
    .await;
    let finish = json!({"id":"one","expected":"0".repeat(64)});
    let result = post(&app, "finish", finish.clone()).await;
    let rev = result["rev"].as_str().unwrap();
    let key = format!("file:{rev}:{}", sha(b"dir/a.drawio"));
    {
        let db = data.lock().unwrap();
        assert_eq!(db.keys.last(), Some(&key));
        assert_eq!(db.state[&key]["hash"], hash);
        assert!(db.state[&key]["count"].as_u64().unwrap() > 1);
        assert_eq!(db.state[&format!("{key}:0")]["offset"], 0);
    }
    let app = router(REPO.into(), url).unwrap();
    assert_eq!(post(&app, "finish", finish).await, result);
    let list = post(&app, "list", json!({"ref":"artifact/edit","cursor":""})).await;
    assert_eq!(list[0]["hash"], hash);
    assert_eq!(list[0]["path"], "dir/a.drawio");
    let branch = read_edit_branch(&app).await;
    assert_eq!(branch.creator, "writer");
    assert_eq!(hex::encode(branch.latest), rev);
    let stale = request(
        "/edge/finish",
        REPO,
        json!({"id":"one","expected":"1".repeat(64)}),
    );
    assert_eq!(
        app.clone().oneshot(stale).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    let diagram = post(
        &app,
        "drawio",
        json!({"path":"dir/a.drawio","base":hash,"content":"<mxfile/>"}),
    )
    .await;
    assert_eq!(diagram["ref"], "artifact/edit");
    let stale = request(
        "/edge/drawio",
        REPO,
        json!({"path":"dir/a.drawio","base":hash,"content":"<mxfile>other</mxfile>"}),
    );
    assert_eq!(
        app.oneshot(stale).await.unwrap().status(),
        StatusCode::CONFLICT
    );
}

async fn read_edit_branch(app: &Router) -> lore_proto::lore::model::v1::Branch {
    use bytes::Buf;
    use bytes::BufMut;
    use bytes::BytesMut;
    use lore_proto::lore::revision::v1::BranchGetRequest;
    use lore_proto::lore::revision::v1::BranchGetResponse;
    use lore_proto::lore::revision::v1::branch_get_request::Query;
    use prost::Message;
    let input = BranchGetRequest {
        query: Some(Query::Name("artifact/edit".into())),
    };
    let mut frame = BytesMut::new();
    frame.put_u8(0);
    frame.put_u32(input.encoded_len() as u32);
    input.encode(&mut frame).unwrap();
    let mut req = request(
        "/lore.revision.v1.RevisionService/BranchGet",
        REPO,
        Value::Null,
    );
    *req.body_mut() = Body::from(frame.freeze());
    let response = app.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut data = to_bytes(response.into_body(), 65536).await.unwrap();
    assert_eq!(data.get_u8(), 0);
    let len = data.get_u32();
    BranchGetResponse::decode(data.split_to(len as usize))
        .unwrap()
        .branch
        .unwrap()
}
// Two messages on each stream exercise the binary adapter in both directions.
#[tokio::test]
async fn storage_stream_round_trip() {
    use bytes::Buf;
    use bytes::BufMut;
    use bytes::BytesMut;
    use lore_proto::lore::model::v1::Address;
    use lore_proto::lore::model::v1::Fragment;
    use lore_proto::lore::storage::v1::GetResponse;
    use lore_proto::lore::storage::v1::PutRequest;
    use prost::Message;
    let (url, _) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    let mut put = BytesMut::new();
    let mut get = BytesMut::new();
    for value in *b"ab" {
        let payload = Bytes::from(vec![value; 32]);
        let address = Address {
            hash: Bytes::copy_from_slice(blake3::hash(&payload).as_bytes()),
            context: Bytes::from(vec![1; 16]),
        };
        get.put_u8(0);
        get.put_u32(address.encoded_len() as u32);
        address.encode(&mut get).unwrap();
        let msg = PutRequest {
            address: Some(address),
            payload: Some(payload),
            fragment: Some(Fragment {
                flags: 0,
                size_content: 32,
                size_payload: 32,
            }),
        };
        put.put_u8(0);
        put.put_u32(msg.encoded_len() as u32);
        msg.encode(&mut put).unwrap();
    }
    for (method, bytes) in [("Put", put), ("Get", get)] {
        let mut req = request(
            &format!("/lore.storage.v1.StorageService/{method}"),
            REPO,
            json!({}),
        );
        *req.body_mut() = Body::from(bytes.freeze());
        let response = app.clone().oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut data = to_bytes(response.into_body(), 65536).await.unwrap();
        let mut values = Vec::new();
        for _ in 0..2 {
            assert_eq!(data.get_u8(), 0);
            let len = data.get_u32();
            let item = data.split_to(len as usize);
            if method == "Get" {
                values.push(GetResponse::decode(item).unwrap().payload);
            }
        }
        assert_eq!(data.get_u8(), 128);
        if method == "Get" {
            values.sort();
            assert_eq!(
                values,
                [Bytes::from(vec![b'a'; 32]), Bytes::from(vec![b'b'; 32])]
            );
        }
    }
}

#[tokio::test]
async fn container_entry_point_serves_ready_without_local_configuration() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_loreserver"))
        .args(["--config", "/etc/lore/config"])
        .env("LORE_EDGE_REPOSITORY", REPO)
        .env("LORE_EDGE_STORE", "http://127.0.0.1:1")
        .env("LORE_EDGE_PORT", port.to_string())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!("http://127.0.0.1:{port}");
    let response = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            assert!(child.try_wait().unwrap().is_none());
            if let Ok(response) = client.get(format!("{url}/ready")).send().await {
                break response;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let denied = client
        .post(format!("{url}/edge/list"))
        .header("x-lore-repo", "foreign")
        .header("x-lore-actor", "writer")
        .header("x-lore-call", "synthetic")
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    child.kill().await.unwrap();
}
