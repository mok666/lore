// Copyright 2026 Lore contributors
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
    fail: Option<&'static str>,
    fail_leaf: Option<u64>,
    fail_latest: bool,
    fail_latest_write: bool,
    fail_metadata_read: bool,
    metadata_reads: usize,
    latest_reads: usize,
    reads: usize,
    requests: usize,
    blob_reads: HashMap<String, usize>,
    attempts: Vec<String>,
    hold: Option<Arc<tokio::sync::Notify>>,
    entered: Arc<tokio::sync::Notify>,
    second_calls: usize,
    redirect: bool,
    read_only: bool,
    lose_main_reply: bool,
    fail_claim_read: bool,
    after_claim_read: Option<Arc<tokio::sync::Notify>>,
    after_claim: Option<Arc<tokio::sync::Notify>>,
    before_write: Option<(String, Arc<tokio::sync::Notify>)>,
    pointer_reads: usize,
    reached: usize,
    leaked: bool,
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
    let call = h.get("x-lore-call").and_then(|v| v.to_str().ok());
    let wait = {
        let mut db = data.lock().unwrap();
        if call == Some("second") {
            db.second_calls += 1;
            return StatusCode::FORBIDDEN.into_response();
        }
        let wait = db.hold.clone();
        if wait.is_some() {
            db.entered.notify_one();
        }
        wait
    };
    if let Some(wait) = wait {
        wait.notified().await;
    }
    let pointer = uri.path()
        == format!(
            "/state/state:keys:{}",
            lore_storage::KeyType::RepositoryMetadata as u8
        );
    if method == Method::POST {
        let pause = data
            .lock()
            .unwrap()
            .before_write
            .take_if(|(path, _)| uri.path() == path.as_str());
        if let Some((_, release)) = pause {
            data.lock().unwrap().entered.notify_one();
            release.notified().await;
        }
    }
    let (response, pause) = {
        let mut db = data.lock().unwrap();
        if pointer && method == Method::GET {
            db.pointer_reads += 1;
        }
        let claim_read = method == Method::GET
            && uri.path()
                == format!(
                    "/state/state:keys:{}",
                    lore_storage::KeyType::BranchId as u8
                );
        let response = store_response(&mut db, method, uri, h, body);
        let pause = if db.lose_main_reply && response.status() == StatusCode::SERVICE_UNAVAILABLE {
            db.lose_main_reply = false;
            db.entered.notify_one();
            db.after_claim.take()
        } else if claim_read && db.after_claim_read.is_some() {
            db.entered.notify_one();
            db.after_claim_read.take()
        } else {
            None
        };
        (response, pause)
    };
    if let Some(release) = pause {
        release.notified().await;
    }
    response
}

fn store_response(db: &mut Data, method: Method, uri: Uri, h: HeaderMap, body: Bytes) -> Response {
    db.requests += 1;
    if uri.path() == "/destination" {
        db.reached += 1;
        db.leaked |= h.contains_key("x-lore-call");
        return StatusCode::OK.into_response();
    }
    if db.redirect {
        return (StatusCode::FOUND, [("location", "/destination")]).into_response();
    }
    if h.get("x-lore-call").and_then(|v| v.to_str().ok()) != Some("temporary") {
        return StatusCode::FORBIDDEN.into_response();
    }
    if db.read_only && method == Method::POST {
        return StatusCode::FORBIDDEN.into_response();
    }
    if uri.path() == "/blobs" {
        assert!(body.len() <= 8 << 20 && !body.is_empty());
        let digest = sha(&body);
        db.blobs.insert(digest.clone(), body);
        return Json(json!({"sha256":digest})).into_response();
    }
    if let Some(key) = uri.path().strip_prefix("/blobs/") {
        *db.blob_reads.entry(key.into()).or_default() += 1;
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
        if db.fail_claim_read
            && key == format!("state:keys:{}", lore_storage::KeyType::BranchId as u8)
        {
            db.fail_claim_read = false;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        if key
            == format!(
                "state:keys:{}",
                lore_storage::KeyType::BranchLatestPointer as u8
            )
        {
            db.latest_reads += 1;
        }
        if db.fail_latest
            && !db.keys.is_empty()
            && key
                == format!(
                    "state:keys:{}",
                    lore_storage::KeyType::BranchLatestPointer as u8
                )
        {
            db.fail_latest = false;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        if key == format!("state:keys:{}", lore_storage::KeyType::BranchMetadata as u8) {
            db.metadata_reads += 1;
            if std::mem::take(&mut db.fail_metadata_read) {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
        db.reads += usize::from(key.starts_with("file:"));
        return Json(current).into_response();
    }
    db.attempts.push(key.into());
    if db.fail_latest_write
        && key
            == format!(
                "state:keys:{}",
                lore_storage::KeyType::BranchLatestPointer as u8
            )
    {
        db.fail_latest_write = false;
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if key.starts_with("file:")
        && db
            .fail_leaf
            .is_some_and(|n| key.ends_with(&format!(":{n}")))
    {
        db.fail_leaf = None;
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if db.fail.is_some_and(|needle| key.contains(needle)) {
        db.fail = None;
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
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
    if db.lose_main_reply && key == format!("state:keys:{}", lore_storage::KeyType::BranchId as u8)
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn fixture() -> (String, Arc<Mutex<Data>>) {
    let data = Arc::new(Mutex::new(Data::default()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/{*path}", any(store))
        .layer(axum::extract::DefaultBodyLimit::max(8 << 20))
        .with_state(data.clone());
    // Drop the mock store with the test runtime. It has no Lore execution context.
    #[allow(clippy::disallowed_methods)]
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, data)
}

async fn post(app: &Router, op: &str, body: Value) -> Value {
    post_request(app, request(&format!("/edge/{op}"), REPO, body)).await
}

async fn post_request(app: &Router, req: Request<Body>) -> Value {
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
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
        json!({"id":"one","path":"dir/note.txt","parts":1}),
    )
    .await;
    post(
        &app,
        "putPart",
        json!({"id":"one","seq":0,"size":300000,"hash":hash,"sha256":digest}),
    )
    .await;
    let finish = json!({"id":"one","expected":"0".repeat(64)});
    data.lock().unwrap().fail = Some(":done");
    assert_eq!(
        status(&app, "finish", finish.clone()).await,
        StatusCode::BAD_GATEWAY
    );
    let edit = read_edit_branch(&app).await;
    assert_eq!(default_branch(&app).await, edit);
    let committed = edit.latest;
    let result = post(&app, "finish", finish.clone()).await;
    assert_eq!(result["rev"], hex::encode(committed));
    let rev = result["rev"].as_str().unwrap();
    let key = format!("file:{rev}:{}", sha(b"dir/note.txt"));
    {
        let db = data.lock().unwrap();
        assert_eq!(db.keys.last(), Some(&key));
        assert_eq!(db.state[&key]["hash"], hash);
        assert!(db.state[&key]["count"].as_u64().unwrap() > 1);
        assert_eq!(db.state[&format!("{key}:0")]["offset"], 0);
    }
    // Revision-only records from earlier uploads lack the file hash.
    {
        let mut db = data.lock().unwrap();
        let (_, record) = db
            .state
            .iter_mut()
            .find(|(key, _)| key.ends_with(":done"))
            .unwrap();
        let fields = record.as_object_mut().unwrap();
        fields.remove("base");
        fields.remove("expected_base");
    }
    let app = router(REPO.into(), url).unwrap();
    assert_eq!(post(&app, "finish", finish).await, result);
    let list = post(&app, "list", json!({"ref":"artifact/edit","cursor":""})).await;
    assert_eq!(list[0]["hash"], hash);
    assert_eq!(list[0]["path"], "dir/note.txt");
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
    assert_eq!(result["base"], hash);
    assert_eq!(result["ref"], "artifact/edit");
}

async fn stage(app: &Router, data: &Arc<Mutex<Data>>, id: &str, path: &str, parts: &[&[u8]]) {
    post(
        app,
        "begin",
        json!({"id":id,"path":path,"parts":parts.len()}),
    )
    .await;
    for (seq, part) in parts.iter().enumerate().rev() {
        let digest = sha(part);
        data.lock()
            .unwrap()
            .blobs
            .insert(digest.clone(), Bytes::copy_from_slice(part));
        post(app,"putPart",json!({"id":id,"seq":seq,"size":part.len(),"sha256":digest,"hash":blake3::hash(part).to_string()})).await;
    }
}

async fn finish_upload(app: &Router, body: Value) -> Value {
    let response = app
        .clone()
        .oneshot(request("/edge/finish", REPO, body))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let revision = response.headers()["x-lore-revision"]
        .to_str()
        .unwrap()
        .to_owned();
    let result: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(result["rev"], revision);
    assert_eq!(result["ref"], "artifact/edit");
    result
}

#[tokio::test]
async fn chunks_support_file_preconditions_and_replay() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url.clone()).unwrap();
    stage(&app, &data, "first", "note", &[b"he", b"ll", b"o"]).await;
    let first = finish_upload(&app, json!({"id":"first","expected":"0".repeat(64)})).await;
    assert_eq!(first["base"], blake3::hash(b"hello").to_string());
    stage(&app, &data, "other", "other", &[b"unrelated"]).await;
    let other = finish_upload(&app, json!({"id":"other","expected":first["rev"]})).await;
    stage(&app, &data, "next", "note", &[b"world"]).await;
    for body in [
        json!({"id":"next","expected":first["rev"],"expected_base":first["base"]}),
        json!({"id":"next","expected":other["rev"],"expected_base":other["base"]}),
    ] {
        assert_eq!(status(&app, "finish", body).await, StatusCode::CONFLICT);
    }
    let finish = json!({"id":"next","expected_base":first["base"]});
    data.lock().unwrap().fail = Some(":done");
    assert_eq!(
        status(&app, "finish", finish.clone()).await,
        StatusCode::BAD_GATEWAY
    );
    let committed = read_edit_branch(&app).await.latest;
    let app = router(REPO.into(), url).unwrap();
    let saved = finish_upload(&app, finish.clone()).await;
    assert_eq!(saved["rev"], hex::encode(committed));
    assert_eq!(saved["base"], blake3::hash(b"world").to_string());
    stage(&app, &data, "stale", "note", &[b"stale"]).await;
    assert_eq!(
        status(
            &app,
            "finish",
            json!({"id":"stale","expected_base":first["base"]})
        )
        .await,
        StatusCode::CONFLICT
    );
    assert_eq!(
        status(
            &app,
            "finish",
            json!({"id":"next","expected_base":saved["base"]})
        )
        .await,
        StatusCode::CONFLICT
    );
    assert_eq!(
        finish_upload(
            &app,
            json!({"id":"stale","expected":saved["rev"],"expected_base":saved["base"]})
        )
        .await["base"],
        blake3::hash(b"stale").to_string()
    );
    let latest = read_edit_branch(&app).await.latest;
    let key = format!("file:{}:{}", saved["rev"].as_str().unwrap(), sha(b"note"));
    assert!(data.lock().unwrap().state.remove(&key).is_some());
    assert_eq!(finish_upload(&app, finish).await, saved);
    assert!(data.lock().unwrap().state.contains_key(&key));
    assert_eq!(read_edit_branch(&app).await.latest, latest);
}

#[tokio::test]
async fn finish_returns_the_uploaded_hash_for_case_variants() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    stage(&app, &data, "create", "Dir/Notes", &[b"one"]).await;
    let first = finish_upload(&app, json!({"id":"create","expected":"0".repeat(64)})).await;
    stage(&app, &data, "replace", "dir/notes", &[b"two"]).await;
    let request = json!({"id":"replace","expected":first["rev"]});
    let result = finish_upload(&app, request.clone()).await;
    assert_eq!(result["base"], blake3::hash(b"two").to_string());
    assert_eq!(finish_upload(&app, request.clone()).await, result);
    let rows = post(&app, "list", json!({"ref":"artifact/edit"})).await;
    assert_eq!(rows[0]["hash"], result["base"]);
    assert_eq!(rows[0]["path"], "Dir/Notes");
    {
        let mut db = data.lock().unwrap();
        let (_, done) = db
            .state
            .iter_mut()
            .find(|(key, value)| key.ends_with(":done") && value["rev"] == result["rev"])
            .unwrap();
        done.as_object_mut().unwrap().remove("base");
    }
    assert_eq!(finish_upload(&app, request).await, result);
    stage(&app, &data, "again", "dir/notes", &[b"three"]).await;
    let next = finish_upload(&app, json!({"id":"again","expected_base":result["base"]})).await;
    assert_eq!(next["base"], blake3::hash(b"three").to_string());
}

#[tokio::test]
async fn interrupted_upload_cannot_reapply_after_content_returns() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    stage(&app, &data, "create", "note", &[b"one"]).await;
    let first = finish_upload(&app, json!({"id":"create","expected":"0".repeat(64)})).await;
    stage(&app, &data, "change", "note", &[b"two"]).await;
    let request = json!({"id":"change","expected_base":first["base"]});
    data.lock().unwrap().fail = Some(":done");
    assert_eq!(
        status(&app, "finish", request.clone()).await,
        StatusCode::BAD_GATEWAY
    );
    let committed = hex::encode(read_edit_branch(&app).await.latest);
    stage(&app, &data, "restore", "note", &[b"one"]).await;
    let restored = finish_upload(&app, json!({"id":"restore","expected":committed})).await;
    assert_eq!(restored["base"], first["base"]);
    assert_eq!(status(&app, "finish", request).await, StatusCode::CONFLICT);
    assert_eq!(
        hex::encode(read_edit_branch(&app).await.latest),
        restored["rev"]
    );
}

#[tokio::test]
async fn empty_upload_has_no_parts_or_leaves() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    stage(&app, &data, "empty", "note", &[]).await;
    assert_eq!(
        status(&app, "putPart", json!({"id":"empty","seq":0})).await,
        StatusCode::BAD_REQUEST
    );
    for body in [
        json!({"id":"empty"}),
        json!({"id":"empty","expected_base":null}),
        json!({"id":"empty","expected_base":"bad"}),
    ] {
        assert_eq!(status(&app, "finish", body).await, StatusCode::BAD_REQUEST);
    }
    let empty = blake3::hash(b"").to_string();
    assert_eq!(
        status(&app, "finish", json!({"id":"empty","expected_base":empty})).await,
        StatusCode::CONFLICT
    );
    let saved = finish_upload(&app, json!({"id":"empty","expected":"0".repeat(64)})).await;
    assert_eq!(saved["base"], empty);
    let key = format!("file:{}:{}", saved["rev"].as_str().unwrap(), sha(b"note"));
    assert_eq!(data.lock().unwrap().state[&key]["count"], 0);
    stage(&app, &data, "fill", "note", &[b"value"]).await;
    let filled = finish_upload(&app, json!({"id":"fill","expected_base":empty})).await;
    stage(&app, &data, "truncate", "note", &[]).await;
    assert_eq!(
        finish_upload(
            &app,
            json!({"id":"truncate","expected_base":filled["base"]})
        )
        .await["base"],
        empty
    );
}

#[tokio::test]
async fn rejects_inline_writes() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    for invalid in [
        json!({"id":"missing"}),
        json!({"id":"missing","expected_base":null}),
    ] {
        assert_eq!(
            status(&app, "finish", invalid).await,
            StatusCode::BAD_REQUEST
        );
    }
    let body = json!({"id":"one","parts":0,"path":"a","content":"text"});
    assert_eq!(
        status(&app, "save", body.clone()).await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(status(&app, "begin", body).await, StatusCode::BAD_REQUEST);
    assert_eq!(data.lock().unwrap().requests, 0);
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

async fn status(app: &Router, op: &str, v: Value) -> StatusCode {
    app.clone()
        .oneshot(request(&format!("/edge/{op}"), REPO, v))
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn refuses_store_redirects() {
    let (url, data) = fixture().await;
    data.lock().unwrap().redirect = true;
    let app = router(REPO.into(), url).unwrap();
    assert_eq!(
        status(&app, "begin", json!({"id":"x","path":"a","parts":1})).await,
        StatusCode::BAD_GATEWAY
    );
    let db = data.lock().unwrap();
    assert_eq!(db.reached, 0);
    assert!(!db.leaked);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_conformance() {
    use lore_storage::conformance as immutable;
    use lore_storage::mutable_conformance as mutable;
    let (url, data) = fixture().await;
    let id = lore_base::types::Partition::from([17; 16]);
    let (a, b) = lore_server::edge::test_stores(url, id);
    let foreign = lore_base::types::Partition::from([18; 16]);
    assert!(a.clone().get(foreign, Default::default()).await.is_err());
    assert!(
        b.clone()
            .store(
                foreign,
                Default::default(),
                Default::default(),
                lore_storage::KeyType::BranchMetadata
            )
            .await
            .is_err()
    );
    assert!(
        b.clone()
            .list(
                foreign,
                lore_storage::KeyType::BranchMetadata,
                lore_storage::ReadConsistency::Strong
            )
            .await
            .is_err()
    );
    assert_eq!(data.lock().unwrap().requests, 0);
    assert!(
        a.clone()
            .copy(
                id,
                Default::default(),
                id,
                Default::default(),
                lore_storage::immutable_store::CopyBehavior {
                    durable: false,
                    do_not_replicate: false
                }
            )
            .await
            .is_err()
    );
    assert!(
        a.clone()
            .obliterate(id, Default::default(), Arc::default())
            .await
            .is_err()
    );
    immutable::FIXTURE_PARTITION
        .scope(
            Box::new(move || {
                // Each primary fixture expects an empty mutable partition.
                data.lock()
                    .unwrap()
                    .state
                    .retain(|k, _| !k.starts_with("state:keys:"));
                id
            }),
            async {
                immutable::verify_immutable_store(
                    a,
                    immutable::Capabilities::new("edge")
                        .no_copy()
                        .no_obliterate()
                        .known_violations(&[
                            immutable::Check::OtherPartitionNeverMatchesAboveHash,
                            immutable::Check::MatchPrefersTheAskedPartition,
                        ]),
                )
                .await;
                mutable::verify_mutable_store(
                    b,
                    mutable::Capabilities::new("edge").known_violations(&[
                        mutable::Check::LoadDoesNotCrossPartitions,
                        mutable::Check::ListRespectsPartition,
                        mutable::Check::ListNullPartitionMatchesAll,
                    ]),
                )
                .await;
            },
        )
        .await;
}
#[tokio::test]
async fn rejects_ambiguous_headers_and_bad_paths() {
    let app = router("Repo".into(), "http://127.0.0.1:1".into()).unwrap();
    for value in ["Repo", "Repo,Repo", " Repo", "Repo ", "repo", "%52epo"] {
        let mut req = request("/edge/list", value, json!({"ref":"main"}));
        if value == "Repo" {
            req.headers_mut()
                .append("x-lore-repo", "Repo".parse().unwrap());
        }
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    let mut req = request("/edge/list", "Repo", json!({"ref":"main"}));
    req.headers_mut()
        .insert("x-lore-call", "a".repeat(4097).parse().unwrap());
    assert_eq!(
        app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    for path in [
        "../x",
        "/x",
        "a/../b",
        "a\\b",
        "./file",
        "a//b",
        &"a".repeat(1025),
    ] {
        let req = request(
            "/edge/begin",
            "Repo",
            json!({"path":path,"parts":1,"id":"a"}),
        );
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
}

#[tokio::test]
async fn rejects_corrupt_and_oversized_responses() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    post(&app, "begin", json!({"id":"x","path":"a","parts":9})).await;
    for bytes in [
        Bytes::from_static(b"wrong"),
        Bytes::from(vec![0; (8 << 20) + 1]),
    ] {
        let digest = if bytes.len() < 10 {
            sha(b"right")
        } else {
            sha(&bytes)
        };
        let part = json!({"id":"x","seq":0,"size":bytes.len(),"hash":blake3::hash(&bytes).to_string(),"sha256":digest});
        data.lock().unwrap().blobs.insert(digest, bytes);
        assert_eq!(status(&app, "putPart", part).await, StatusCode::BAD_GATEWAY);
    }
    let bytes = Bytes::from(vec![2; 8 << 20]);
    let digest = sha(&bytes);
    let hash = blake3::hash(&bytes).to_string();
    data.lock().unwrap().blobs.insert(digest.clone(), bytes);
    for seq in 0..9 {
        post(
            &app,
            "putPart",
            json!({"id":"x","seq":seq,"size":8<<20,"hash":hash,"sha256":digest}),
        )
        .await;
    }
    let finish = json!({"id":"x","expected":"0".repeat(64)});
    assert_eq!(
        status(&app, "finish", finish.clone()).await,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    {
        let mut db = data.lock().unwrap();
        let key = db.keys[0].clone();
        db.state
            .insert(key, json!({"parts":9,"padding":"a".repeat(100_000)}));
    }
    assert_eq!(
        status(&app, "finish", finish).await,
        StatusCode::BAD_GATEWAY
    );
}

#[tokio::test]
async fn fragment_limits() {
    use lore_base::types::Address;
    use lore_base::types::Fragment;
    use lore_base::types::Partition;
    let (url, data) = fixture().await;
    let id = Partition::from([17; 16]);
    let (store, _) = lore_server::edge::test_stores(url, id);
    let address = Address::default();
    let size = lore_storage::FRAGMENT_SIZE_THRESHOLD + 1;
    let f = Fragment {
        size_payload: size as u32,
        size_content: size as u64,
        flags: 0,
    };
    assert!(
        store
            .clone()
            .put(id, address, f, Some(vec![0; size].into()), false)
            .await
            .unwrap_err()
            .is_oversized()
    );
    let key = format!("state:fragment:{}:{}", address.context, address.hash);
    data.lock().unwrap().state.insert(key, json!([f, ""]));
    assert!(store.get(id, address).await.err().unwrap().is_oversized());
}

async fn revision_rpc(app: &Router, method: &str, input: impl prost::Message) -> Bytes {
    let req = rpc_request(
        &format!("/lore.revision.v1.RevisionService/{method}"),
        input,
    );
    let response = app.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    if response.headers().contains_key("grpc-status") {
        return Bytes::new();
    }
    to_bytes(response.into_body(), 65536).await.unwrap()
}

#[tokio::test]
async fn branch_push_publishes_sparse_tree_and_refuses_links() {
    use lore_base::types::Address;
    use lore_base::types::Context;
    use lore_base::types::Fragment;
    use lore_base::types::FragmentFlags;
    use lore_base::types::FragmentReference;
    use lore_base::types::Hash;
    use lore_base::types::Partition;
    use lore_proto::lore::revision::v1::BranchCreateRequest;
    use lore_proto::lore::revision::v1::BranchPushRequest;
    use lore_revision::metadata::Metadata;
    use lore_revision::node::Node;
    use lore_revision::node::NodeFlags;
    use lore_revision::node::ROOT_NODE;
    use lore_revision::repository::RepositoryContext;
    use lore_server::grpc::handlers::branch_push::try_store_latest;
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url.clone()).unwrap();
    let partition = Partition::from([17; 16]);
    let (immutable, mutable) = lore_server::edge::test_stores(url, partition);
    let r = Arc::new(RepositoryContext::new_server_context(
        immutable.clone(),
        mutable,
        partition,
        lore_revision::state::no_link_traversal(),
    ));
    let branch = Context::from(uuid::Uuid::now_v7());
    let id: Bytes = branch.into();
    let response = revision_rpc(
        &app,
        "BranchCreate",
        BranchCreateRequest {
            id: id.clone(),
            name: "artifact/edit".into(),
            creator: Some("spoof".into()),
            category: lore_revision::branch::default_category().into(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(response[0], 0, "{response:?}");
    assert_eq!(read_edit_branch(&app).await.creator, "writer");
    let execution = lore_server::util::setup_execution("test", String::new(), "writer".into());
    lore_base::runtime::LORE_CONTEXT
        .scope(execution, async {
            let context = Context::from(uuid::Uuid::new_v4());
            let put = async |payload: Bytes, size_content: u64, flags: u32| {
                let hash = Hash::hash_buffer(&payload);
                immutable
                    .clone()
                    .put(
                        partition,
                        Address { context, hash },
                        Fragment {
                            flags,
                            size_content,
                            size_payload: payload.len() as u32,
                        },
                        Some(payload),
                        false,
                    )
                    .await
                    .unwrap();
                hash
            };
            let leaf = put(Bytes::from_static(b"aa"), 2, 0).await;
            let pair = async |start: u64, step: u64, left: Hash, right: Hash| {
                let a = FragmentReference {
                    offset_content: start,
                    hash: left,
                };
                let b = FragmentReference {
                    offset_content: start + step,
                    hash: right,
                };
                put(
                    [a.as_ref(), b.as_ref()].concat().into(),
                    2 * step,
                    FragmentFlags::PayloadFragmented.bits(),
                )
                .await
            };
            let left = pair(0, 2, leaf, Hash::default()).await;
            let right = pair(4, 2, leaf, leaf).await;
            let root = pair(0, 4, left, right).await;
            let mut parent = Hash::default();
            for link in [false, true] {
                let state = if link {
                    lore_revision::state::State::deserialize(r.clone(), parent)
                        .await
                        .unwrap()
                } else {
                    lore_revision::state::State::new()
                };
                for i in 0..if link { 1 } else { 102 } {
                    let name = if link {
                        "link".into()
                    } else {
                        format!("file{i:03}")
                    };
                    let (size, hash) = if link {
                        (2, leaf)
                    } else if i == 0 {
                        (8, root)
                    } else {
                        (0, Hash::default())
                    };
                    state
                        .node_add_staged(
                            r.clone(),
                            ROOT_NODE,
                            Node {
                                flags: if link {NodeFlags::Link.bits()}else{NodeFlags::File.bits()},
                                mode: 0o755,
                                size,
                                address: Address { context, hash },
                                name_hash: lore_storage::hash::hash_string(&name),
                                ..Default::default()
                            },
                            &name,
                        )
                        .await
                        .unwrap();
                }
                let mut metadata = Metadata::new();
                metadata.set_branch(branch).unwrap();
                metadata
                    .set_timestamp(lore_revision::util::time::timestamp())
                    .unwrap();
                metadata
                    .set_string(lore_revision::metadata::CREATED_BY, "writer")
                    .unwrap();
                let rev = lore_revision::commit::commit_in_memory_revision(
                    r.clone(),
                    &lore_server::grpc::get_write_token(),
                    state,
                    metadata,
                    parent,
                    Hash::default(),
                    branch,
                )
                .await
                .unwrap();
                try_store_latest(r.clone(), branch, rev, parent)
                    .await
                    .unwrap();
                let result = revision_rpc(
                    &app,
                    "BranchPush",
                    BranchPushRequest {
                        id: id.clone(),
                        revision_signature: rev.into(),
                        ..Default::default()
                    },
                )
                .await;
                let latest = read_edit_branch(&app).await.latest;
                if link {
                    assert!(result.is_empty());
                    assert_eq!(hex::encode(latest), parent.to_string(), "{result:?}");
                    stage(&app,&data,"mode","file000",&[b"changed"]).await;
                    finish_upload(&app,json!({"id":"mode","expected_base":blake3::hash(b"aa\0\0aaaa").to_string()})).await;
                    let changed=Hash::from(read_edit_branch(&app).await.latest);
                    let tree=lore_revision::state::State::deserialize(r.clone(),changed).await.unwrap();
                    let (file,_)=tree.find_live_subnode_if_present(r.clone(),ROOT_NODE,lore_storage::hash::hash_string("file000")).await.unwrap().unwrap();
                    assert_eq!(tree.node(r.clone(),file).await.unwrap().mode,0o755);
                    return;
                }
                assert_eq!(result[0], 0, "{result:?}");
                assert_eq!(hex::encode(latest), rev.to_string());
                let key = format!("file:{rev}:{}", sha(b"file000"));
                {
                    let mut db = data.lock().unwrap();
                    assert_eq!(db.state[&key]["count"], 4);
                    let mut content = Vec::new();
                    for n in 0..4 {
                        let row = &db.state[&format!("{key}:{n}")];
                        assert_eq!(row["offset"], n * 2);
                        content.extend_from_slice(&db.blobs[row["sha256"].as_str().unwrap()]);
                    }
                    assert_eq!(content, b"aa\0\0aaaa");
                    assert_eq!(
                        db.state[&format!("file:{rev}:{}", sha(b"file001"))]["count"],
                        0
                    );
                    db.reads = 0;
                }
                let page = post(&app, "list", json!({"ref":"artifact/edit"})).await;
                assert_eq!(page.as_array().unwrap().len(), 100);
                assert_eq!(data.lock().unwrap().reads, 100);
                assert_eq!(page[0]["hash"], blake3::hash(b"aa\0\0aaaa").to_string());
                assert_eq!(page[1]["hash"], blake3::hash(b"").to_string());
                let tail = post(
                    &app,
                    "list",
                    json!({"ref":"artifact/edit","cursor":page[99]["path"]}),
                )
                .await;
                assert_eq!(tail.as_array().unwrap().len(), 2);
                assert_eq!(data.lock().unwrap().reads, 102);
                parent = rev;
            }
        })
        .await;
}

// Empty protobufs may fail method validation, but every allowed path must reach gRPC-Web.
#[tokio::test]
async fn allowed_rpc_routes() {
    let (url, _data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    for (service, methods) in [
        (
            "storage.v1.StorageService",
            "Get GetMetadata GetResolved Query Verify MutableLoad Put PutResolved MutableStore MutableCompareAndSwap",
        ),
        (
            "revision.v1.RevisionService",
            "BranchGet BranchList BranchMetadataGet RevisionList BranchPush BranchCreate BranchDelete BranchMetadataSet",
        ),
        ("environment.v1.EnvironmentService", "EnvironmentGet"),
        (
            "repository.v1.RepositoryService",
            "RepositoryGet RepositoryList RepositoryMetadataGet",
        ),
        ("user.v1.RepositoryRegistryService", "RepositoryList"),
        ("user.v1.UserService", "UserGet UserFind"),
    ] {
        for method in methods.split_whitespace() {
            let mut req = request(&format!("/lore.{service}/{method}"), REPO, Value::Null);
            let mut body = vec![0, 0, 0, 0, 0];
            if matches!(method, "RepositoryGet" | "RepositoryMetadataGet") {
                body[4] = 18;
                body.extend_from_slice(&[10, 16]);
                body.extend_from_slice(&[17; 16]);
            }
            *req.body_mut() = Body::from(body);
            let response = app.clone().oneshot(req).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{method}");
            assert_eq!(
                response.headers()["content-type"],
                "application/grpc-web+proto",
                "{method}"
            );
        }
    }
}

#[tokio::test]
async fn file_request_limit_is_uniform() {
    let (url, _) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    for route in ["list", "begin", "putPart", "finish"] {
        let mut req = request(&format!("/edge/{route}"), REPO, Value::Null);
        *req.body_mut() = Body::from(vec![0; (8 << 20) + 1]);
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
    }
}

#[test]
fn refuses_both_kinds_of_link() {
    use lore_revision::node::Node;
    use lore_revision::node::NodeExtFlags;
    use lore_revision::node::NodeFlags;
    use lore_server::edge::publishable;
    let mut file = Node {
        flags: NodeFlags::File.bits(),
        ..Default::default()
    };
    assert!(publishable(&file));
    file.ext_flags = NodeExtFlags::Symlink.bits();
    assert!(!publishable(&file));
    assert!(!publishable(&Node {
        flags: NodeFlags::Link.bits(),
        ..Default::default()
    }));
}

#[tokio::test]
async fn stalled_request_cannot_hold_shutdown_open() {
    use std::time::Duration;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/stall", listener.local_addr().unwrap());
    let started = Arc::new(tokio::sync::Notify::new());
    let shutdown = started.clone().notified_owned();
    let app = Router::new().route(
        "/stall",
        any(move || async move {
            started.notify_one();
            std::future::pending::<StatusCode>().await
        }),
    );
    let server = lore_server::edge::serve(listener, app, shutdown, Duration::from_millis(50));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    tokio::select! {
        result=server=>assert!(result.unwrap_err().is::<tokio::time::error::Elapsed>()),
        _=client.get(url).send()=>panic!("request ended before shutdown"),
        _=tokio::time::sleep(Duration::from_secs(10))=>panic!("shutdown stalled"),
    }
}

fn rpc_request(path: &str, input: impl prost::Message) -> Request<Body> {
    use bytes::BufMut;
    let mut frame = bytes::BytesMut::new();
    frame.put_u8(0);
    frame.put_u32(input.encoded_len() as u32);
    input.encode(&mut frame).unwrap();
    let mut req = request(path, REPO, Value::Null);
    *req.body_mut() = Body::from(frame.freeze());
    req
}

#[tokio::test]
async fn discovery_filters() {
    use lore_proto::lore::repository::v1::RepositoryListRequest;
    use lore_proto::lore::user::v1::UserFindRequest;
    use lore_proto::lore::user::v1::UserGetRequest;
    use lore_proto::lore::user::v1::UserGetResponse;
    use lore_proto::lore::user::v1::user_find_request::Query;
    use prost::Message;
    let (url, _) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    let call = async |req: Request<Body>| {
        let response = app.clone().oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), 65536).await.unwrap()
    };
    for (creator, flag) in [
        (None, 0),
        (Some(String::new()), 0),
        (Some("other".into()), 128),
    ] {
        let result = call(rpc_request(
            "/lore.repository.v1.RepositoryService/RepositoryList",
            RepositoryListRequest { creator },
        ))
        .await;
        assert_eq!(result[0], flag);
    }
    for name in ["writer", "other", ""] {
        for req in [
            rpc_request(
                "/lore.user.v1.UserService/UserGet",
                UserGetRequest {
                    id: vec![name.into()],
                    ..Default::default()
                },
            ),
            rpc_request(
                "/lore.user.v1.UserService/UserFind",
                UserFindRequest {
                    query: Some(Query::Username(name.into())),
                    ..Default::default()
                },
            ),
            rpc_request(
                "/lore.user.v1.UserService/UserFind",
                UserFindRequest {
                    query: Some(Query::DisplayName(name.into())),
                    ..Default::default()
                },
            ),
        ] {
            let result = call(req).await;
            let n = u32::from_be_bytes(result[1..5].try_into().unwrap()) as usize;
            assert_eq!(
                UserGetResponse::decode(result.slice(5..5 + n))
                    .unwrap()
                    .user
                    .len(),
                usize::from(name == "writer")
            );
        }
    }
}

#[tokio::test]
async fn branch_list_does_not_join_another_call() {
    use lore_proto::lore::revision::v1::BranchListRequest;
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    let release = Arc::new(tokio::sync::Notify::new());
    let entered = {
        let mut db = data.lock().unwrap();
        db.hold = Some(release.clone());
        db.entered.clone()
    };
    let run = async |call: &'static str| {
        let mut req = rpc_request(
            "/lore.revision.v1.RevisionService/BranchList",
            BranchListRequest::default(),
        );
        req.headers_mut()
            .insert("x-lore-call", call.parse().unwrap());
        let response = app.clone().oneshot(req).await.unwrap();
        to_bytes(response.into_body(), 65536).await.unwrap()
    };
    let second = async {
        entered.notified().await;
        run("second").await;
        data.lock().unwrap().hold = None;
        release.notify_waiters();
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(run("temporary"), second);
    })
    .await
    .unwrap();
    assert!(data.lock().unwrap().second_calls > 0);
}

async fn create_branch(
    app: &Router,
    name: &str,
    stack: Vec<lore_proto::lore::model::v1::BranchPoint>,
) -> (lore_base::types::Context, Bytes) {
    use lore_proto::lore::revision::v1::BranchCreateRequest;
    let id = lore_base::types::Context::from(uuid::Uuid::now_v7());
    let result = revision_rpc(
        app,
        "BranchCreate",
        BranchCreateRequest {
            id: id.into(),
            name: name.into(),
            category: lore_revision::branch::default_category().into(),
            stack,
            ..Default::default()
        },
    )
    .await;
    (id, result)
}

async fn with_repository<
    F: AsyncFnOnce(
        Router,
        Arc<Mutex<Data>>,
        Arc<lore_revision::repository::RepositoryContext>,
        lore_base::types::Context,
    ),
>(
    run: F,
) {
    with_branch("main", run).await;
}

async fn with_branch(
    name: &str,
    run: impl AsyncFnOnce(
        Router,
        Arc<Mutex<Data>>,
        Arc<lore_revision::repository::RepositoryContext>,
        lore_base::types::Context,
    ),
) {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url.clone()).unwrap();
    let repo = repository_context(url);
    let (branch, response) = create_branch(&app, name, vec![]).await;
    assert_eq!(response[0], 0);
    let execution = lore_server::util::setup_execution("test", String::new(), "writer".into());
    lore_base::runtime::LORE_CONTEXT
        .scope(execution, run(app, data, repo, branch))
        .await;
}

#[tokio::test]
async fn branch_metadata_accepts_durable_leaf() {
    with_repository(async |app, _, repo, branch| {
        use lore_proto::lore::revision::v1::BranchMetadataSetRequest;
        use lore_revision::metadata::Metadata;
        let current = lore_revision::branch::metadata_hash(repo.clone(), branch)
            .await
            .unwrap();
        let mut metadata = Metadata::deserialize(repo.clone(), current).await.unwrap();
        let address = lore_revision::immutable::write(
            repo.clone(),
            Default::default(),
            Bytes::from_static(b"binary"),
            Default::default(),
        )
        .await
        .unwrap();
        metadata.set_address("payload", address).unwrap();
        let updated = metadata.serialize(repo.clone()).await.unwrap();
        let result = revision_rpc(
            &app,
            "BranchMetadataSet",
            BranchMetadataSetRequest {
                id: branch.into(),
                expected: current.into(),
                updated: updated.into(),
            },
        )
        .await;
        assert!(!result.is_empty());
        assert_eq!(
            lore_revision::branch::metadata_hash(repo, branch)
                .await
                .unwrap(),
            updated
        );
    })
    .await;
}

async fn unpushed(
    repo: Arc<lore_revision::repository::RepositoryContext>,
    branch: lore_base::types::Context,
    size: u64,
    link: bool,
) -> lore_base::types::Hash {
    let address = lore_revision::immutable::write(
        repo.clone(),
        lore_base::types::Context::from(uuid::Uuid::new_v4()),
        Bytes::from_static(b"abc"),
        Default::default(),
    )
    .await
    .unwrap();
    revision_with_file(repo, branch, size, link, address).await
}

async fn revision_with_file(
    repo: Arc<lore_revision::repository::RepositoryContext>,
    branch: lore_base::types::Context,
    size: u64,
    link: bool,
    address: lore_base::types::Address,
) -> lore_base::types::Hash {
    use lore_revision::metadata::Metadata;
    use lore_revision::node::Node;
    use lore_revision::node::NodeFlags;
    use lore_revision::node::ROOT_NODE;
    let state = lore_revision::state::State::new();
    state
        .node_add_staged(
            repo.clone(),
            ROOT_NODE,
            Node {
                flags: if link {
                    NodeFlags::Link.bits()
                } else {
                    NodeFlags::File.bits()
                },
                mode: 0o644,
                name_hash: lore_storage::hash::hash_string("file"),
                size,
                address,
                ..Default::default()
            },
            "file",
        )
        .await
        .unwrap();
    let mut metadata = Metadata::new();
    metadata.set_branch(branch).unwrap();
    metadata
        .set_timestamp(lore_revision::util::time::timestamp())
        .unwrap();
    metadata
        .set_string(lore_revision::metadata::CREATED_BY, "writer")
        .unwrap();
    let rev = lore_revision::commit::commit_in_memory_revision(
        repo.clone(),
        &lore_server::grpc::get_write_token(),
        state,
        metadata,
        Default::default(),
        Default::default(),
        branch,
    )
    .await
    .unwrap();
    lore_server::grpc::handlers::branch_push::try_store_latest(
        repo,
        branch,
        rev,
        Default::default(),
    )
    .await
    .unwrap();
    rev
}

#[tokio::test]
async fn invalid_size_cannot_advance_branch() {
    with_repository(async |app, _, repo, branch| {
        let rev = unpushed(repo.clone(), branch, 4, false).await;
        let result = revision_rpc(
            &app,
            "BranchPush",
            lore_proto::lore::revision::v1::BranchPushRequest {
                id: branch.into(),
                revision_signature: rev.into(),
                ..Default::default()
            },
        )
        .await;
        assert!(
            lore_revision::branch::load_latest(repo, branch)
                .await
                .unwrap()
                .is_zero()
        );
        assert!(result.is_empty());
    })
    .await;
}

#[tokio::test]
async fn create_checks_and_publishes_inherited_revision() {
    with_repository(async |app, _, repo, branch| {
        for (name, size, link) in [
            ("child", 3, false),
            ("invalid", 4, false),
            ("linked", 3, true),
        ] {
            let rev = unpushed(repo.clone(), branch, size, link).await;
            let (_, result) = create_branch(
                &app,
                name,
                vec![lore_proto::lore::model::v1::BranchPoint {
                    branch_id: branch.into(),
                    revision_signature: rev.into(),
                }],
            )
            .await;
            if name == "child" {
                assert!(!result.is_empty());
                assert_eq!(post(&app, "list", json!({"ref":name})).await[0]["size"], 3);
            } else {
                assert!(result.is_empty());
                assert!(
                    lore_revision::branch::load_name_to_id_local(repo.clone(), name)
                        .await
                        .unwrap_err()
                        .is_branch_not_found()
                );
            }
        }
    })
    .await;
}

#[tokio::test]
async fn empty_branch_listing_checks_metadata_once() {
    with_repository(async |app, data, _, _| {
        let before = data.lock().unwrap().metadata_reads;
        assert_eq!(post(&app, "list", json!({"ref":"main"})).await, json!([]));
        assert_eq!(data.lock().unwrap().metadata_reads - before, 1);
    })
    .await;
}

#[tokio::test]
async fn file_operations_refuse_stale_edit_mappings() {
    use lore_proto::lore::revision::v1::BranchDeleteRequest;
    use lore_revision::branch;
    with_repository(async |app, data, repo, main| {
        let name = "artifact/edit";
        let rev = unpushed(repo.clone(), main, 3, false).await;
        let (edit, created) = create_branch(
            &app,
            name,
            vec![lore_proto::lore::model::v1::BranchPoint {
                branch_id: main.into(),
                revision_signature: rev.into(),
            }],
        )
        .await;
        assert!(!created.is_empty());
        let original = post(&app, "list", json!({"ref":name})).await;
        stage(&app, &data, "change", "file", &[b"changed"]).await;
        let update = json!({"id":"change","expected":rev,"expected_base":original[0]["hash"]});
        assert!(
            !revision_rpc(
                &app,
                "BranchDelete",
                BranchDeleteRequest { id: edit.into() }
            )
            .await
            .is_empty()
        );
        // Without an edit branch, a stale source must also block creation.
        branch::claim_name(repo.clone(), "main", main, edit)
            .await
            .unwrap();
        assert_eq!(
            status(&app, "finish", update.clone()).await,
            StatusCode::CONFLICT
        );
        assert!(
            branch::load_name_to_id_local(repo.clone(), name)
                .await
                .unwrap_err()
                .is_branch_not_found()
        );
        branch::claim_name(repo.clone(), "main", edit, main)
            .await
            .unwrap();

        // Reproduce an archive interrupted between stamping metadata and releasing the name.
        branch::claim_name(repo.clone(), name, Default::default(), edit)
            .await
            .unwrap();
        let listing = status(&app, "list", json!({"ref":name})).await;
        let editing = status(&app, "finish", update.clone()).await;
        assert_eq!(
            (listing, editing),
            (StatusCode::CONFLICT, StatusCode::CONFLICT)
        );
        assert_eq!(branch::load_latest(repo.clone(), edit).await.unwrap(), rev);
        assert_eq!(
            branch::load_name_to_id_local(repo.clone(), name)
                .await
                .unwrap(),
            edit
        );

        // A stale mapping may also point at a live branch under a different name.
        branch::claim_name(repo.clone(), name, edit, main)
            .await
            .unwrap();
        assert_eq!(
            status(&app, "list", json!({"ref":name})).await,
            StatusCode::CONFLICT
        );
        assert_eq!(
            status(&app, "finish", update.clone()).await,
            StatusCode::CONFLICT
        );
        assert!(
            branch::load_latest(repo.clone(), main)
                .await
                .unwrap()
                .is_zero()
        );

        let missing = lore_base::types::Context::from(uuid::Uuid::now_v7());
        branch::claim_name(repo.clone(), name, main, missing)
            .await
            .unwrap();
        assert_eq!(
            status(&app, "list", json!({"ref":name})).await,
            StatusCode::CONFLICT
        );
        assert_eq!(status(&app, "finish", update).await, StatusCode::CONFLICT);
        assert_eq!(
            branch::load_name_to_id_local(repo, name).await.unwrap(),
            missing
        );
    })
    .await;
}

#[tokio::test]
async fn edit_recovers_missing_inherited_pointer() {
    with_repository(async |app,data,repo,branch|{
    let rev=unpushed(repo.clone(),branch,3,false).await;
    let (edit,result)=create_branch(&app,"artifact/edit",vec![lore_proto::lore::model::v1::BranchPoint{branch_id:branch.into(),revision_signature:rev.into()}]).await;
    assert!(!result.is_empty());
    lore_server::grpc::handlers::branch_push::try_store_latest(repo.clone(),edit,rev,Default::default()).await.unwrap();
    let bytes=Bytes::from_static(b"def");let digest=sha(&bytes);
    data.lock().unwrap().blobs.insert(digest.clone(),bytes.clone());
    post(&app,"begin",json!({"id":"repair","path":"added","parts":1})).await;
    post(&app,"putPart",json!({"id":"repair","seq":0,"size":3,"sha256":digest,"hash":blake3::hash(&bytes).to_string()})).await;
    let result=post(&app,"finish",json!({"id":"repair","expected":rev})).await;
    let stored=lore_revision::state::State::deserialize(repo,result["rev"].as_str().unwrap().parse().unwrap()).await.unwrap();
    assert_eq!(stored.parent_self(),rev);
    assert_eq!(post(&app,"list",json!({"ref":"artifact/edit"})).await.as_array().unwrap().len(),2);
 }).await;
}

#[tokio::test]
async fn interrupted_publication_resumes_after_restart() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url.clone()).unwrap();
    let bytes = Bytes::from(vec![4; 1_200_001]);
    let digest = sha(&bytes);
    data.lock()
        .unwrap()
        .blobs
        .insert(digest.clone(), bytes.clone());
    post(
        &app,
        "begin",
        json!({"id":"resume","parts":1,"path":"large"}),
    )
    .await;
    post(&app,"putPart",json!({"id":"resume","seq":0,"size":bytes.len(),"sha256":digest,"hash":blake3::hash(&bytes).to_string()})).await;
    let finish = json!({"id":"resume","expected":"0".repeat(64)});
    for n in [1, 2] {
        data.lock().unwrap().fail_leaf = Some(n);
        assert_eq!(
            status(
                &router(REPO.into(), url.clone()).unwrap(),
                "finish",
                finish.clone()
            )
            .await,
            StatusCode::BAD_GATEWAY
        );
    }
    let result = post(&router(REPO.into(), url).unwrap(), "finish", finish).await;
    let key = format!("file:{}:{}", result["rev"].as_str().unwrap(), sha(b"large"));
    let db = data.lock().unwrap();
    assert_eq!(db.state[&key]["hash"], blake3::hash(&bytes).to_string());
    assert_eq!(
        db.attempts
            .iter()
            .filter(|k| **k == format!("{key}:0"))
            .count(),
        1
    );
}

#[tokio::test]
async fn sparse_push_resumes_with_bounded_store_calls() {
    use lore_base::types::Address;
    use lore_base::types::Context;
    use lore_base::types::Fragment;
    use lore_base::types::FragmentFlags;
    use lore_base::types::FragmentReference;
    use lore_base::types::Hash;
    with_repository(async |app, data, repo, branch| {
        let bytes = Bytes::from(FragmentReference {
            hash: Hash::default(),
            offset_content: 0,
        });
        let address = Address {
            hash: Hash::hash_buffer(&bytes),
            context: Context::from(uuid::Uuid::new_v4()),
        };
        let size = 128 << 20;
        repo.immutable_store()
            .put(
                repo.id,
                address,
                Fragment {
                    flags: FragmentFlags::PayloadFragmented.bits(),
                    size_content: size,
                    size_payload: bytes.len() as u32,
                },
                Some(bytes),
                false,
            )
            .await
            .unwrap();
        let rev = revision_with_file(repo, branch, size, false, address).await;
        let push = async || {
            revision_rpc(
                &app,
                "BranchPush",
                lore_proto::lore::revision::v1::BranchPushRequest {
                    id: branch.into(),
                    revision_signature: rev.into(),
                    ..Default::default()
                },
            )
            .await
        };
        let key = format!("file:{rev}:{}", sha(b"file"));
        for n in [128, 256, 384] {
            data.lock().unwrap().fail_leaf = Some(n);
            assert!(push().await.is_empty());
            let mut db = data.lock().unwrap();
            assert!(!db.state.contains_key(&key));
            assert_eq!(db.state[&format!("state:progress:{key}")]["count"], n);
            db.requests = 0;
        }
        assert!(!push().await.is_empty());
        let mut expected = blake3::Hasher::new();
        let zeros = vec![0; 256 << 10];
        for _ in 0..512 {
            expected.update(&zeros);
        }
        let db = data.lock().unwrap();
        assert_eq!(db.state[&key]["hash"], expected.finalize().to_string());
        assert_eq!(db.state[&key]["count"], 512);
        assert!(db.requests < 700, "{} store calls", db.requests);
        assert_eq!(
            db.attempts
                .iter()
                .filter(|k| **k == format!("{key}:0"))
                .count(),
            1
        );
    })
    .await;
}

#[tokio::test]
async fn repeated_create_repairs_interrupted_index() {
    with_repository(async |app, data, repo, branch| {
        let rev = unpushed(repo.clone(), branch, 3, false).await;
        let req = lore_proto::lore::revision::v1::BranchCreateRequest {
            id: lore_base::types::Context::from(uuid::Uuid::now_v7()).into(),
            name: "retry".into(),
            category: lore_revision::branch::default_category().into(),
            stack: vec![lore_proto::lore::model::v1::BranchPoint {
                branch_id: branch.into(),
                revision_signature: rev.into(),
            }],
            ..Default::default()
        };
        data.lock().unwrap().fail_leaf = Some(0);
        assert!(
            revision_rpc(&app, "BranchCreate", req.clone())
                .await
                .is_empty()
        );
        let id = lore_base::types::Context::from(req.id.clone());
        lore_server::grpc::handlers::branch_push::try_store_latest(
            repo.clone(),
            id,
            rev,
            Default::default(),
        )
        .await
        .unwrap();
        // Completing a missing inherited revision succeeds. Once the branch
        // is complete a replay only repairs the missing index.
        assert_eq!(
            revision_rpc(&app, "BranchCreate", req.clone())
                .await
                .first(),
            Some(&0)
        );
        let key = format!("file:{rev}:{}", sha(b"file"));
        assert!(data.lock().unwrap().state.remove(&key).is_some());
        let retry = rpc_request("/lore.revision.v1.RevisionService/BranchCreate", req);
        let response = app.clone().oneshot(retry).await.unwrap();
        assert_eq!(response.headers()["grpc-status"], "6");
        assert_eq!(
            lore_revision::branch::load_latest(repo, id).await.unwrap(),
            rev
        );
        assert_eq!(
            post(&app, "list", json!({"ref":"retry"})).await[0]["size"],
            3
        );
    })
    .await;
}

#[tokio::test]
async fn repeated_push_skips_checked_content() {
    with_repository(async |app, data, repo, branch| {
        let bytes = Bytes::from(
            (0..275_000u32)
                .flat_map(u32::to_le_bytes)
                .collect::<Vec<_>>(),
        );
        let address = lore_revision::immutable::write(
            repo.clone(),
            lore_base::types::Context::from(uuid::Uuid::new_v4()),
            bytes.clone(),
            Default::default(),
        )
        .await
        .unwrap();
        let rev = revision_with_file(repo, branch, bytes.len() as u64, false, address).await;
        let push = async || {
            revision_rpc(
                &app,
                "BranchPush",
                lore_proto::lore::revision::v1::BranchPushRequest {
                    id: branch.into(),
                    revision_signature: rev.into(),
                    ..Default::default()
                },
            )
            .await
        };
        let key = format!("file:{rev}:{}", sha(b"file"));
        data.lock().unwrap().fail_leaf = Some(1);
        assert!(push().await.is_empty());
        let digest = {
            let mut db = data.lock().unwrap();
            db.blob_reads.clear();
            db.state[&format!("{key}:0")]["sha256"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        assert!(!push().await.is_empty());
        let db = data.lock().unwrap();
        assert_eq!(db.state[&key]["hash"], blake3::hash(&bytes).to_string());
        assert!(!db.blob_reads.contains_key(&digest));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn unary_body_has_a_deadline() {
    let app = router(REPO.into(), "http://127.0.0.1:1".into()).unwrap();
    for path in [
        "/lore.user.v1.UserService/UserGet",
        "/lore.revision.v1.RevisionService/BranchGet",
        "/lore.storage.v1.StorageService/MutableLoad",
        "/lore.environment.v1.EnvironmentService/EnvironmentGet",
    ] {
        let mut req = request(path, REPO, Value::Null);
        *req.body_mut() = Body::from_stream(futures::stream::pending::<std::io::Result<Bytes>>());
        let response =
            tokio::time::timeout(std::time::Duration::from_secs(61), app.clone().oneshot(req))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    }
}

#[tokio::test(start_paused = true)]
async fn receive_budget_is_shared_and_released() {
    let app = router(REPO.into(), "http://127.0.0.1:1".into()).unwrap();
    let stalled = || {
        let mut req = request("/edge/finish", REPO, Value::Null);
        *req.body_mut() = Body::from_stream(futures::stream::pending::<std::io::Result<Bytes>>());
        Box::pin(app.clone().oneshot(req))
    };
    let mut pending = [stalled(), stalled(), stalled()];
    for request in &mut pending {
        assert!(futures::poll!(request).is_pending());
    }
    assert_eq!(
        status(&app, "finish", Value::Null).await,
        StatusCode::TOO_MANY_REQUESTS
    );
    let [first, second, third] = pending;
    drop(first);
    assert_eq!(
        status(&app, "finish", Value::Null).await,
        StatusCode::BAD_REQUEST
    );
    for request in [second, third] {
        assert_eq!(request.await.unwrap().status(), StatusCode::REQUEST_TIMEOUT);
    }
    for request in &mut [stalled(), stalled(), stalled()] {
        assert!(futures::poll!(request).is_pending());
    }
}

#[tokio::test]
async fn parsed_file_bodies_stay_bounded_during_store_reads() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    data.lock().unwrap().hold = Some(Arc::new(tokio::sync::Notify::new()));
    let mut requests: Vec<_> = (0..3)
        .map(|_| {
            Box::pin(app.clone().oneshot(request(
                "/edge/list",
                REPO,
                json!({"ref":"main","extra":"ignored"}),
            )))
        })
        .collect();
    for read in &mut requests {
        assert!(futures::poll!(read).is_pending());
    }
    assert_eq!(
        status(&app, "finish", Value::Null).await,
        StatusCode::TOO_MANY_REQUESTS
    );
    drop(requests);
    let assembling = || {
        Box::pin(app.clone().oneshot(request(
            "/edge/finish",
            REPO,
            json!({"id":"waiting","expected":"0".repeat(64)}),
        )))
    };
    let mut first = assembling();
    let mut second = assembling();
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(
        status(&app, "finish", Value::Null).await,
        StatusCode::TOO_MANY_REQUESTS
    );
    drop(first);
    assert_eq!(
        status(&app, "finish", Value::Null).await,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn discovery_skips_a_stale_name_mapping() {
    with_repository(async |app, _, repo, main| {
        let (edit, response) = create_branch(&app, "Artifact/Edit", vec![]).await;
        assert!(!response.is_empty());
        assert_eq!(default_branch(&app).await.id, Bytes::from(main));
        let (other, response) = create_branch(&app, "other", vec![]).await;
        assert!(!response.is_empty());
        lore_revision::branch::claim_name(repo.clone(), "main", main, other)
            .await
            .unwrap();
        assert_eq!(
            status(&app, "bootstrap", json!({})).await,
            StatusCode::CONFLICT
        );
        assert_eq!(default_branch(&app).await.id, Bytes::from(edit));
        let absent = lore_base::types::Context::from(uuid::Uuid::now_v7());
        lore_revision::branch::claim_name(repo, "main", other, absent)
            .await
            .unwrap();
        assert_eq!(
            status(&app, "bootstrap", json!({})).await,
            StatusCode::CONFLICT
        );
        assert_eq!(repository_record(&app).await.metadata.as_ref(), &[0; 32]);
        assert_eq!(default_branch(&app).await.id, Bytes::from(edit));
    })
    .await;
}

#[tokio::test]
async fn create_conflict_preserves_already_exists() {
    with_repository(async |app, _, _, main| {
        let request = rpc_request(
            "/lore.revision.v1.RevisionService/BranchCreate",
            lore_proto::lore::revision::v1::BranchCreateRequest {
                id: main.into(),
                name: "unused".into(),
                category: lore_revision::branch::default_category().into(),
                ..Default::default()
            },
        );
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.headers()["grpc-status"], "6");
    })
    .await;
}

#[tokio::test]
async fn empty_repository_has_no_default_and_metadata_reads_skip_branch_lookups() {
    use bytes::Buf;
    use lore_proto::lore::repository::v1 as repository;
    use prost::Message;
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    let record = repository_record(&app).await;
    assert!(record.default_branch_id.is_empty());
    assert!(record.default_branch_name.is_empty());
    let before = data.lock().unwrap().requests;
    let request = rpc_request(
        "/lore.repository.v1.RepositoryService/RepositoryMetadataGet",
        repository::RepositoryMetadataGetRequest { id: record.id },
    );
    let response = app.oneshot(request).await.unwrap();
    let mut frame = to_bytes(response.into_body(), 65536).await.unwrap();
    assert_eq!(frame.get_u8(), 0);
    let len = frame.get_u32();
    let result =
        repository::RepositoryMetadataGetResponse::decode(frame.split_to(len as usize)).unwrap();
    assert_eq!(result.metadata, record.metadata);
    assert_eq!(data.lock().unwrap().requests - before, 1);
}

fn repository_context(url: String) -> Arc<lore_revision::repository::RepositoryContext> {
    let id = lore_base::types::Partition::from([17; 16]);
    let (a, b) = lore_server::edge::test_stores(url, id);
    Arc::new(
        lore_revision::repository::RepositoryContext::new_server_context(
            a,
            b,
            id,
            lore_revision::state::no_link_traversal(),
        ),
    )
}

#[tokio::test]
async fn bootstrap_supplies_clone_metadata_and_main() {
    use bytes::Buf;
    use lore_base::types::Hash;
    use lore_proto::lore::revision::v1 as revision;
    use lore_revision::repository;
    use prost::Message;

    let (url, data) = fixture().await;
    let app = router(REPO.into(), url.clone()).unwrap();
    let repo = repository_context(url);
    let execution = lore_server::util::setup_execution("test", String::new(), "writer".into());
    lore_base::runtime::LORE_CONTEXT
        .scope(execution, async {
            let before = repository_record(&app).await;
            let missing = repository::metadata(repo.clone(), Hash::from(before.metadata)).await;
            assert!(missing.unwrap_err().is_file_not_found());
            let mut req = request("/edge/bootstrap", REPO, json!({}));
            *req.body_mut() = Body::empty();
            let first = post_request(&app, req).await;
            let record = repository_record(&app).await;
            let id = lore_storage::hash::hash_slice(b"main").to_context();
            assert_eq!(record.default_branch_id.as_ref(), id.data());
            assert_eq!(record.default_branch_name, "main");
            assert_eq!(
                first,
                json!({
                    "initialized": true,
                    "default_branch": hex::encode(id.data()),
                    "metadata": hex::encode(&record.metadata),
                })
            );
            let metadata = repository::metadata(repo, Hash::from(record.metadata.clone()))
                .await
                .unwrap();
            assert_eq!(metadata.name, REPO);
            assert_eq!(metadata.default_branch, id);
            assert_eq!(metadata.default_branch_name, "main");
            assert_eq!(metadata.creator, "writer");
            assert_ne!(metadata.created, 0);
            assert_eq!(record.creator, metadata.creator);
            assert_eq!(record.created, metadata.created);
            let branch = default_branch(&app).await;
            let mut frame =
                revision_rpc(&app, "BranchList", revision::BranchListRequest::default()).await;
            assert_eq!(frame.get_u8(), 0);
            let len = frame.get_u32();
            let listed =
                revision::BranchListResponse::decode(frame.split_to(len as usize)).unwrap();
            assert_eq!(listed.branch.unwrap().id, branch.id);

            data.lock().unwrap().read_only = true;
            let again = post(&app, "bootstrap", json!({})).await;
            assert_eq!(again["initialized"], false);
            assert_eq!(again["metadata"], first["metadata"]);
            assert_eq!(again["default_branch"], first["default_branch"]);
            assert_eq!(repository_record(&app).await, record);
        })
        .await;
}

#[tokio::test]
async fn bootstrap_converges_across_gateways() {
    let (url, _) = fixture().await;
    let a = router(REPO.into(), url.clone()).unwrap();
    let b = router(REPO.into(), url).unwrap();
    let other = || {
        let mut req = request("/edge/bootstrap", REPO, json!({}));
        req.headers_mut()
            .insert("x-lore-actor", "other".parse().unwrap());
        post_request(&b, req)
    };
    let (left, right) = tokio::join!(post(&a, "bootstrap", json!({})), other());
    assert!(left["initialized"] == true || right["initialized"] == true);
    let record = repository_record(&a).await;
    assert!(matches!(record.creator.as_str(), "writer" | "other"));
    assert_ne!(record.created, 0);
    for result in [left, right] {
        assert_eq!(result["metadata"], hex::encode(&record.metadata));
        assert_eq!(
            result["default_branch"],
            hex::encode(&record.default_branch_id)
        );
    }
    let (left, right) = tokio::join!(post(&a, "bootstrap", json!({})), other());
    assert_eq!(left, right);
    assert_eq!(left["initialized"], false);
    assert_eq!(repository_record(&b).await, record);
}

#[tokio::test]
async fn bootstrap_never_restores_archived_main() {
    use lore_proto::lore::revision::v1 as revision;
    use lore_revision::repository;

    with_branch("artifact/edit", async |app, data, repo, parent| {
        let rev = unpushed(repo.clone(), parent, 3, false).await;
        let id = lore_storage::hash::hash_slice(b"main").to_context();
        let created = revision_rpc(
            &app,
            "BranchCreate",
            revision::BranchCreateRequest {
                id: id.into(),
                name: "main".into(),
                category: lore_revision::branch::default_category().into(),
                stack: vec![lore_proto::lore::model::v1::BranchPoint {
                    branch_id: parent.into(),
                    revision_signature: rev.into(),
                }],
                ..Default::default()
            },
        )
        .await;
        assert_eq!(created[0], 0);
        let (entered, release) = pause_write(&data, lore_storage::KeyType::BranchMetadata);
        let bootstrap = async {
            entered.notified().await;
            let initial = status(&app, "bootstrap", json!({})).await;
            release.notify_one();
            initial
        };
        let (initial, deleted) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(
                bootstrap,
                revision_rpc(
                    &app,
                    "BranchDelete",
                    revision::BranchDeleteRequest { id: id.into() }
                )
            )
        })
        .await
        .unwrap();
        assert!(!deleted.is_empty());
        assert_eq!(initial, StatusCode::CONFLICT);
        assert!(
            repository::metadata_hash(repo.clone())
                .await
                .unwrap_err()
                .is_address_not_found()
        );
        assert_eq!(default_branch(&app).await.id, Bytes::from(parent));
        let before = data.lock().unwrap().state.clone();
        assert_eq!(
            status(&app, "bootstrap", json!({})).await,
            StatusCode::CONFLICT
        );
        assert_eq!(data.lock().unwrap().state, before);

        let metadata = repository::RepositoryMetadata {
            name: REPO.into(),
            default_branch: parent,
            default_branch_name: "artifact/edit".into(),
            creator: "original".into(),
            created: 123,
            ..Default::default()
        };
        let hash = repository::metadata_store(repo.clone(), metadata)
            .await
            .unwrap();
        repository::metadata_store_hash(repo, hash).await.unwrap();
        let before = data.lock().unwrap().state.clone();
        let answer = post(&app, "bootstrap", json!({})).await;
        assert_eq!(answer["initialized"], false);
        assert_eq!(answer["default_branch"], hex::encode(parent.data()));
        assert_eq!(data.lock().unwrap().state, before);
        assert_eq!(default_branch(&app).await.id, Bytes::from(parent));
    })
    .await;
}

#[tokio::test]
async fn bootstrap_preserves_a_concurrent_success_after_lost_claim_reply() {
    lost_claim_reply(false, false).await;
}

#[tokio::test]
async fn bootstrap_keeps_main_after_branch_create_loses_its_reply() {
    lost_claim_reply(true, false).await;
}

#[tokio::test]
async fn bootstrap_keeps_main_when_branch_create_cannot_confirm_its_claim() {
    lost_claim_reply(true, true).await;
}

#[tokio::test]
async fn bootstrap_keeps_a_shared_id_after_an_empty_claim_read() {
    empty_claim_read(false).await;
}

#[tokio::test]
async fn bootstrap_keeps_a_retried_branch_after_an_empty_claim_read() {
    empty_claim_read(true).await;
}

async fn empty_claim_read(retry: bool) {
    use lore_proto::lore::revision::v1::BranchCreateRequest;

    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    let id = if retry {
        lore_base::types::Context::from(uuid::Uuid::now_v7())
    } else {
        lore_storage::hash::hash_slice(b"main").to_context()
    };
    let (entered, release) = pause_write(&data, lore_storage::KeyType::BranchId);
    let input = BranchCreateRequest {
        id: id.into(),
        name: "main".into(),
        category: lore_revision::branch::default_category().into(),
        ..Default::default()
    };
    let create = revision_rpc(&app, "BranchCreate", input.clone());
    let publish = async {
        entered.notified().await;
        let resume = Arc::new(tokio::sync::Notify::new());
        {
            let mut db = data.lock().unwrap();
            db.fail = Some("state:keys:");
            db.after_claim_read = Some(resume.clone());
        }
        release.notify_one();
        // Another caller can claim this same ID before BranchCreate
        // receives the empty response.
        entered.notified().await;
        if retry {
            let frame = revision_rpc(&app, "BranchCreate", input).await;
            assert_eq!(frame.first(), Some(&0));
        }
        let result = post(&app, "bootstrap", json!({})).await;
        resume.notify_one();
        result
    };
    let (frame, result) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(create, publish)
    })
    .await
    .unwrap();
    assert_ne!(frame.first(), Some(&0));
    assert_eq!(result["default_branch"], hex::encode(id.data()));
    assert_eq!(default_branch(&app).await.name, "main");
    assert_eq!(
        post(&app, "bootstrap", json!({})).await["initialized"],
        false
    );
}

#[tokio::test]
async fn branch_create_retry_keeps_the_parent_revision_after_a_failed_claim() {
    retry_child_create(ChildFailure::BeforeWrite).await;
}

#[tokio::test]
async fn branch_create_retry_recovers_an_inherited_revision_after_losing_both_replies() {
    retry_child_create(ChildFailure::LostReply).await;
}

#[tokio::test]
async fn branch_create_retry_checks_the_interrupted_child_identity() {
    retry_child_create(ChildFailure::CheckIdentity).await;
}

#[tokio::test]
async fn branch_create_retry_survives_a_delayed_empty_read() {
    retry_child_create(ChildFailure::DelayedRead).await;
}

#[tokio::test]
async fn branch_create_retry_replaces_a_stale_name_after_a_store_error() {
    retry_child_create(ChildFailure::StaleName).await;
}

#[tokio::test]
async fn branch_create_retry_survives_a_delayed_name_conflict() {
    retry_child_create(ChildFailure::DelayedConflict).await;
}

#[tokio::test]
async fn a_delayed_child_claim_releases_the_name_after_archive() {
    concurrent_child_create(ChildRace::Archive).await;
}

#[tokio::test]
async fn a_delayed_child_claim_releases_the_name_after_archive_without_latest() {
    concurrent_child_create(ChildRace::ArchiveWithoutLatest).await;
}

#[tokio::test]
async fn a_delayed_child_claim_checks_again_after_a_metadata_read_error() {
    concurrent_child_create(ChildRace::ArchiveReadError).await;
}

#[tokio::test]
async fn a_delayed_child_latest_returns_already_exists_after_another_writer_finishes() {
    concurrent_child_create(ChildRace::Complete).await;
}

fn child_request(
    id: lore_base::types::Context,
    parent: lore_base::types::Context,
    rev: lore_base::types::Hash,
) -> lore_proto::lore::revision::v1::BranchCreateRequest {
    lore_proto::lore::revision::v1::BranchCreateRequest {
        id: id.into(),
        name: "child".into(),
        category: lore_revision::branch::default_category().into(),
        stack: vec![lore_proto::lore::model::v1::BranchPoint {
            branch_id: parent.into(),
            revision_signature: rev.into(),
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn a_delayed_child_claim_preserves_a_concurrent_metadata_edit() {
    use lore_revision::branch;

    with_repository(async |app, data, repo, parent| {
        let rev = unpushed(repo.clone(), parent, 3, false).await;
        let id = lore_base::types::Context::from(uuid::Uuid::now_v7());
        let (entered, release) = pause_write(&data, lore_storage::KeyType::BranchId);
        let create = revision_rpc(&app, "BranchCreate", child_request(id, parent, rev));
        let edit = async {
            entered.notified().await;
            let original = branch::metadata_hash(repo.clone(), id).await.unwrap();
            let mut metadata = branch::load_metadata(repo.clone(), original).await.unwrap();
            metadata.set_bool(branch::PROTECT, true).unwrap();
            let edited = metadata.serialize(repo.clone()).await.unwrap();
            let held =
                branch::mutable_try_store(repo.clone(), branch::METADATA, id, original, edited)
                    .await
                    .unwrap();
            assert_eq!(held, original);
            release.notify_one();
            edited
        };
        let (created, edited) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(create, edit)
        })
        .await
        .unwrap();
        assert_eq!(created.first(), Some(&0));
        assert_eq!(
            branch::metadata_hash(repo.clone(), id).await.unwrap(),
            edited
        );
        assert_eq!(branch::load_latest(repo, id).await.unwrap(), rev);
    })
    .await;
}

#[derive(Clone, Copy, PartialEq)]
enum ChildRace {
    Complete,
    Archive,
    ArchiveWithoutLatest,
    ArchiveReadError,
}

async fn concurrent_child_create(race: ChildRace) {
    use lore_proto::lore::revision::v1::BranchDeleteRequest;
    use lore_revision::branch;
    use lore_storage::KeyType;

    let archive = race != ChildRace::Complete;
    let read_error = race == ChildRace::ArchiveReadError;
    let interrupted = race == ChildRace::ArchiveWithoutLatest || read_error;
    with_repository(async |app, data, repo, parent| {
        let rev = unpushed(repo.clone(), parent, 3, false).await;
        let id = lore_base::types::Context::from(uuid::Uuid::now_v7());
        let input = child_request(id, parent, rev);
        let (entered, release) = pause_write(
            &data,
            if archive {
                KeyType::BranchId
            } else {
                KeyType::BranchLatestPointer
            },
        );
        let first = app.clone().oneshot(rpc_request(
            "/lore.revision.v1.RevisionService/BranchCreate",
            input.clone(),
        ));
        let finish = async {
            entered.notified().await;
            data.lock().unwrap().fail_latest_write = interrupted;
            let created = revision_rpc(&app, "BranchCreate", input).await;
            if interrupted {
                assert!(!data.lock().unwrap().fail_latest_write);
                assert!(created.is_empty());
                assert!(
                    branch::load_latest(repo.clone(), id)
                        .await
                        .unwrap()
                        .is_zero()
                );
            } else {
                assert_eq!(created.first(), Some(&0));
            }
            if archive {
                let deleted =
                    revision_rpc(&app, "BranchDelete", BranchDeleteRequest { id: id.into() }).await;
                assert_eq!(deleted.first(), Some(&0));
            }
            data.lock().unwrap().fail_metadata_read = read_error;
            release.notify_one();
        };
        let (response, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(first, finish)
        })
        .await
        .unwrap();
        let response = response.unwrap();
        if read_error {
            assert!(!data.lock().unwrap().fail_metadata_read);
            assert_eq!(response.headers()["grpc-status"], "13");
        } else {
            assert_eq!(response.headers()["grpc-status"], "6");
        }
        if archive {
            let metadata = branch::metadata_local(repo.clone(), id).await.unwrap();
            assert!(metadata.get_u64(branch::ARCHIVED).is_ok());
            let latest = branch::load_latest(repo.clone(), id).await.unwrap();
            assert_eq!(latest, if interrupted { Default::default() } else { rev });
            assert!(
                branch::load_name_to_id_local(repo, "child")
                    .await
                    .unwrap_err()
                    .is_branch_not_found()
            );
            let replacement = lore_base::types::Context::from(uuid::Uuid::now_v7());
            let created = revision_rpc(
                &app,
                "BranchCreate",
                child_request(replacement, parent, rev),
            )
            .await;
            assert_eq!(created.first(), Some(&0));
        } else {
            assert_eq!(
                post(&app, "list", json!({"ref":"child"})).await[0]["size"],
                3
            );
        }
    })
    .await;
}

#[derive(Clone, Copy, PartialEq)]
enum ChildFailure {
    DelayedConflict,
    BeforeWrite,
    LostReply,
    CheckIdentity,
    DelayedRead,
    StaleName,
}

async fn retry_child_create(failure: ChildFailure) {
    use bytes::Buf;
    use prost::Message;

    with_repository(async |app, data, repo, parent| {
        let rev = unpushed(repo.clone(), parent, 3, false).await;
        let id = lore_base::types::Context::from(uuid::Uuid::now_v7());
        let input = child_request(id, parent, rev);
        if failure == ChildFailure::StaleName {
            let stale = lore_base::types::Context::from(uuid::Uuid::now_v7());
            lore_revision::branch::claim_name(repo.clone(), "child", Default::default(), stale)
                .await
                .unwrap();
        }
        let retry = || {
            app.clone().oneshot(rpc_request(
                "/lore.revision.v1.RevisionService/BranchCreate",
                input.clone(),
            ))
        };
        let (entered, release) = pause_write(&data, lore_storage::KeyType::BranchId);
        let fail = async {
            entered.notified().await;
            let delayed = matches!(
                failure,
                ChildFailure::DelayedRead | ChildFailure::DelayedConflict
            );
            if failure == ChildFailure::DelayedConflict {
                // Change the expected mapping while the original CAS is in flight.
                let stale = lore_base::types::Context::from(uuid::Uuid::now_v7());
                lore_revision::branch::claim_name(repo.clone(), "child", Default::default(), stale)
                    .await
                    .unwrap();
            }
            let resume = Arc::new(tokio::sync::Notify::new());
            {
                let mut db = data.lock().unwrap();
                if matches!(
                    failure,
                    ChildFailure::LostReply | ChildFailure::CheckIdentity
                ) {
                    db.lose_main_reply = true;
                    db.fail_claim_read = true;
                } else {
                    db.fail = (failure != ChildFailure::DelayedConflict).then_some("state:keys:");
                    db.fail_claim_read = failure == ChildFailure::StaleName;
                    if delayed {
                        db.after_claim_read = Some(resume.clone());
                    }
                }
            }
            release.notify_one();
            if delayed {
                entered.notified().await;
                let response = retry().await.unwrap();
                resume.notify_one();
                Some(response)
            } else {
                None
            }
        };
        let (frame, concurrent) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(revision_rpc(&app, "BranchCreate", input.clone()), fail)
        })
        .await
        .unwrap();
        assert_ne!(frame.first(), Some(&0));
        if failure == ChildFailure::CheckIdentity {
            let before = data.lock().unwrap().state.clone();
            let mut wrong_parent = input.clone();
            wrong_parent.stack[0].branch_id = id.into();
            let mut wrong_category = input.clone();
            wrong_category.category = "other".into();
            let mut wrong_name = input.clone();
            wrong_name.name = "other".into();
            for (actor, request) in [
                ("other", input.clone()),
                ("writer", wrong_parent),
                ("writer", wrong_name),
                ("writer", wrong_category),
            ] {
                let mut request =
                    rpc_request("/lore.revision.v1.RevisionService/BranchCreate", request);
                request
                    .headers_mut()
                    .insert("x-lore-actor", actor.parse().unwrap());
                let rejected = app.clone().oneshot(request).await.unwrap();
                assert_eq!(rejected.headers()["grpc-status"], "6");
                assert_eq!(data.lock().unwrap().state, before);
            }
        }
        let original = if failure == ChildFailure::CheckIdentity {
            Some(
                lore_revision::branch::metadata_hash(repo.clone(), id)
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let response = match concurrent {
            Some(response) => response,
            None => retry().await.unwrap(),
        };
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get("grpc-status"), None);
        let mut frame = to_bytes(response.into_body(), 65536).await.unwrap();
        assert_eq!(frame.get_u8(), 0);
        let len = frame.get_u32();
        let created = lore_proto::lore::revision::v1::BranchCreateResponse::decode(
            frame.split_to(len as usize),
        )
        .unwrap()
        .branch
        .unwrap();
        assert_eq!(created.id.as_ref(), id.data());
        if let Some(original) = original {
            assert_eq!(
                original,
                lore_revision::branch::metadata_hash(repo.clone(), id)
                    .await
                    .unwrap()
            );
        }
        assert_eq!(created.latest, Bytes::from(rev));
        assert_eq!(
            post(&app, "list", json!({"ref":"child"})).await[0]["size"],
            3
        );
        assert_eq!(
            lore_revision::branch::load_latest_local(repo, id)
                .await
                .unwrap(),
            rev
        );
    })
    .await;
}

async fn name_only_main(url: String) -> Arc<lore_revision::repository::RepositoryContext> {
    let repo = repository_context(url);
    let id = lore_storage::hash::hash_slice(b"main").to_context();
    lore_revision::branch::claim_name(repo.clone(), "main", Default::default(), id)
        .await
        .unwrap();
    repo
}

#[tokio::test]
async fn bootstrap_recovers_a_name_without_reading_the_missing_pointer_twice() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url.clone()).unwrap();
    let id = lore_storage::hash::hash_slice(b"main").to_context();
    name_only_main(url).await;
    let result = post(&app, "bootstrap", json!({})).await;
    assert_ne!(result["default_branch"], hex::encode(id.data()));
    // One lookup and one compare-and-swap.
    assert_eq!(data.lock().unwrap().metadata_reads, 2);
    assert_eq!(data.lock().unwrap().latest_reads, 1);
}

#[tokio::test]
async fn bootstrap_recovery_rejects_history_on_either_id() {
    use lore_base::types::Hash;
    use lore_revision::branch;

    for seed in [b"main".as_slice(), b"edge/bootstrap\xffmain"] {
        let (url, data) = fixture().await;
        let app = router(REPO.into(), url.clone()).unwrap();
        let repo = name_only_main(url).await;
        let id = lore_storage::hash::hash_slice(seed).to_context();
        branch::mutable_try_store(repo, branch::LATEST, id, Hash::default(), Hash::from_u64(1))
            .await
            .unwrap();
        let before = data.lock().unwrap().state.clone();
        assert_eq!(
            status(&app, "bootstrap", json!({})).await,
            StatusCode::CONFLICT
        );
        assert_eq!(data.lock().unwrap().state, before);
    }
}

#[tokio::test]
async fn bootstrap_recovery_fences_a_stale_branch_create() {
    stale_branch_create(false).await;
}

#[tokio::test]
async fn bootstrap_recovery_prevents_refilling_the_stale_id() {
    stale_branch_create(true).await;
}

async fn stale_branch_create(refill: bool) {
    use lore_base::types::Hash;
    use lore_revision::repository;

    let (url, data) = fixture().await;
    let a = router(REPO.into(), url.clone()).unwrap();
    let b = router(REPO.into(), url.clone()).unwrap();
    let repo = name_only_main(url).await;

    let (entered, release) = pause_write(&data, lore_storage::KeyType::BranchId);
    let recover = async {
        entered.notified().await;
        if refill {
            let frame = revision_rpc(
                &b,
                "BranchCreate",
                lore_proto::lore::revision::v1::BranchCreateRequest {
                    id: lore_storage::hash::hash_slice(b"main").to_context().into(),
                    name: "main".into(),
                    category: lore_revision::branch::default_category().into(),
                    ..Default::default()
                },
            )
            .await;
            assert_ne!(frame.first(), Some(&0));
        }
        let result = post(&b, "bootstrap", json!({})).await;
        assert_eq!(result["initialized"], true);
        let branch = default_branch(&b).await;
        assert_eq!(result["default_branch"], hex::encode(&branch.id));
        release.notify_one();
        (result, branch)
    };
    let ((other, frame), (result, branch)) =
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(create_branch(&a, "main", vec![]), recover)
        })
        .await
        .unwrap();

    let record = repository_record(&b).await;
    let execution = lore_server::util::setup_execution("test", String::new(), "writer".into());
    let saved = lore_base::runtime::LORE_CONTEXT
        .scope(
            execution,
            repository::metadata(repo, Hash::from(record.metadata.clone())),
        )
        .await
        .unwrap();
    assert_eq!(saved.default_branch.data(), branch.id.as_ref());
    assert_eq!(record.default_branch_id, branch.id);
    assert_eq!(saved.default_branch_name, record.default_branch_name);
    assert_ne!(saved.default_branch, other);
    assert_ne!(frame.first(), Some(&0));
    assert_eq!(default_branch(&b).await, branch);
    let retry = post(&b, "bootstrap", json!({})).await;
    assert_eq!(retry["initialized"], false);
    assert_eq!(retry["default_branch"], result["default_branch"]);
    assert_eq!(retry["metadata"], result["metadata"]);
}

#[tokio::test]
async fn bootstrap_recovery_adopts_a_branch_create_that_won_the_claim() {
    let (url, data) = fixture().await;
    let a = router(REPO.into(), url.clone()).unwrap();
    let b = router(REPO.into(), url.clone()).unwrap();
    name_only_main(url).await;
    let (entered, release) = pause_write(&data, lore_storage::KeyType::BranchId);
    let create = async {
        entered.notified().await;
        let (winner, frame) = create_branch(&a, "main", vec![]).await;
        assert_eq!(frame.first(), Some(&0));
        release.notify_one();
        winner
    };
    let (winner, result) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(create, post(&b, "bootstrap", json!({})))
    })
    .await
    .unwrap();
    assert_eq!(result["default_branch"], hex::encode(winner.data()));
    assert_eq!(default_branch(&b).await.id.as_ref(), winner.data());
    assert_eq!(post(&b, "bootstrap", json!({})).await["initialized"], false);
}

#[tokio::test]
async fn bootstrap_reuses_recovery_metadata_after_a_failed_name_write() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url.clone()).unwrap();
    name_only_main(url).await;
    let (entered, release) = pause_write(&data, lore_storage::KeyType::BranchId);
    let fail = async {
        entered.notified().await;
        data.lock().unwrap().fail = Some("state:keys:");
        release.notify_one();
    };
    let (status, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(status(&app, "bootstrap", json!({})), fail)
    })
    .await
    .unwrap();
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    let key = format!("state:keys:{}", lore_storage::KeyType::BranchMetadata as u8);
    let before = data.lock().unwrap().state[&key].clone();
    let result = post(&app, "bootstrap", json!({})).await;
    assert_eq!(result["initialized"], true);
    assert_eq!(data.lock().unwrap().state[&key], before);
    assert_eq!(default_branch(&app).await.name, "main");
}

async fn lost_claim_reply(via_rpc: bool, fail_confirmation: bool) {
    let (url, data) = fixture().await;
    let a = router(REPO.into(), url.clone()).unwrap();
    let b = router(REPO.into(), url).unwrap();
    let release = Arc::new(tokio::sync::Notify::new());
    let entered = {
        let mut db = data.lock().unwrap();
        db.lose_main_reply = true;
        db.after_claim = Some(release.clone());
        db.entered.clone()
    };
    let second = async {
        entered.notified().await;
        let result = post(&b, "bootstrap", json!({})).await;
        let branch = default_branch(&b).await;
        let record = repository_record(&b).await;
        data.lock().unwrap().fail_claim_read = fail_confirmation;
        release.notify_one();
        (result, branch, record)
    };
    let first = async {
        if via_rpc {
            let (_, frame) = create_branch(&a, "main", vec![]).await;
            !frame.is_empty() && frame[0] == 0
        } else {
            status(&a, "bootstrap", json!({})).await == StatusCode::OK
        }
    };
    let (succeeded, (result, branch, record)) =
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(first, second)
        })
        .await
        .unwrap();
    assert_eq!(repository_record(&b).await, record);
    assert_eq!(default_branch(&b).await, branch);
    assert_eq!(hex::encode(record.metadata), result["metadata"]);
    assert_eq!(succeeded, !fail_confirmation);
    let retry = post(&b, "bootstrap", json!({})).await;
    assert_eq!(retry["initialized"], false);
    assert_eq!(retry["default_branch"], result["default_branch"]);
    assert_eq!(retry["metadata"], result["metadata"]);
}

#[tokio::test]
async fn bootstrap_rejects_unreadable_metadata() {
    with_repository(async |app, data, repo, _| {
        lore_revision::repository::metadata_store_hash(
            repo,
            lore_base::types::Hash::hash_buffer(b"missing"),
        )
        .await
        .unwrap();
        let before = data.lock().unwrap().state.clone();
        assert_eq!(
            status(&app, "bootstrap", json!({})).await,
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(data.lock().unwrap().state, before);
    })
    .await;
}

#[tokio::test]
async fn bootstrap_refuses_inconsistent_defaults_without_writes() {
    use lore_revision::repository;
    with_repository(async |app, data, repo, id| {
        for (name, branch, branch_name) in [
            ("other", id, "main"),
            (REPO, Default::default(), "main"),
            (REPO, id, "artifact/edit"),
        ] {
            let metadata = repository::RepositoryMetadata {
                name: name.into(),
                default_branch: branch,
                default_branch_name: branch_name.into(),
                creator: "original".into(),
                created: 123,
                ..Default::default()
            };
            let hash = repository::metadata_store(repo.clone(), metadata)
                .await
                .unwrap();
            repository::metadata_store_hash(repo.clone(), hash)
                .await
                .unwrap();
            let before = data.lock().unwrap().state.clone();
            assert_eq!(
                status(&app, "bootstrap", json!({})).await,
                StatusCode::CONFLICT
            );
            assert_eq!(data.lock().unwrap().state, before);
        }
    })
    .await;
}

fn pause_write(
    data: &Mutex<Data>,
    key: lore_storage::KeyType,
) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
    let release = Arc::new(tokio::sync::Notify::new());
    let mut db = data.lock().unwrap();
    db.before_write = Some((format!("/state/state:keys:{}", key as u8), release.clone()));
    (db.entered.clone(), release)
}

#[tokio::test]
async fn bootstrap_rejects_an_unreadable_cas_winner() {
    with_repository(async |app, data, repo, _| {
        let (entered, release) = pause_write(&data, lore_storage::KeyType::RepositoryMetadata);
        let missing = lore_base::types::Hash::hash_buffer(b"missing");
        let winner = async {
            entered.notified().await;
            lore_revision::repository::metadata_store_hash(repo.clone(), missing)
                .await
                .unwrap();
            release.notify_one();
        };
        let (loser, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(status(&app, "bootstrap", json!({})), winner)
        })
        .await
        .unwrap();
        assert_eq!(loser, StatusCode::BAD_GATEWAY);
        assert_eq!(
            lore_revision::repository::metadata_hash(repo)
                .await
                .unwrap(),
            missing
        );
    })
    .await;
}

#[tokio::test]
async fn bootstrap_checks_the_cas_winner_without_reloading_the_pointer() {
    with_repository(async |app, data, _, _| {
        let (entered, release) = pause_write(&data, lore_storage::KeyType::RepositoryMetadata);
        let winner = async {
            entered.notified().await;
            let mut req = request("/edge/bootstrap", REPO, json!({}));
            req.headers_mut()
                .insert("x-lore-actor", "winner".parse().unwrap());
            let answer = post_request(&app, req).await;
            data.lock().unwrap().pointer_reads = 0;
            release.notify_one();
            answer
        };
        let (loser, winner) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(post(&app, "bootstrap", json!({})), winner)
        })
        .await
        .unwrap();
        assert_eq!(winner["initialized"], true);
        assert_eq!(loser["initialized"], false);
        assert_eq!(loser["metadata"], winner["metadata"]);
        // The store refreshes its snapshot once after the rejected CAS.
        assert_eq!(data.lock().unwrap().pointer_reads, 1);
        assert_eq!(repository_record(&app).await.creator, "winner");
    })
    .await;
}

#[tokio::test]
async fn bootstrap_retries_after_losing_the_name_claim_reply() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    data.lock().unwrap().lose_main_reply = true;
    assert_eq!(
        post(&app, "bootstrap", json!({})).await["initialized"],
        true
    );
    let result = post(&app, "bootstrap", json!({})).await;
    assert_eq!(result["initialized"], false);
    assert_eq!(default_branch(&app).await.name, "main");
}

#[tokio::test]
async fn bootstrap_preserves_existing_main() {
    with_repository(async |app, _, _, id| {
        let before = default_branch(&app).await;
        let result = post(&app, "bootstrap", json!({})).await;
        assert_eq!(result["initialized"], true);
        assert_eq!(result["default_branch"], hex::encode(id.data()));
        assert_eq!(default_branch(&app).await, before);
    })
    .await;
}

#[tokio::test]
async fn bootstrap_rejects_invalid_bodies_and_denied_writes() {
    let (url, data) = fixture().await;
    let app = router(REPO.into(), url).unwrap();
    let oversized = format!("{}{{}}", " ".repeat(1023));
    for body in ["{", "null", "[]", r#"{"name":"other"}"#, &oversized] {
        let mut req = request("/edge/bootstrap", REPO, json!({}));
        *req.body_mut() = Body::from(body.to_owned());
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(data.lock().unwrap().requests, 0);
    data.lock().unwrap().read_only = true;
    assert_eq!(
        status(&app, "bootstrap", json!({})).await,
        StatusCode::BAD_GATEWAY
    );
    assert!(repository_record(&app).await.default_branch_id.is_empty());
}

async fn repository_record(app: &Router) -> lore_proto::lore::model::v1::Repository {
    use bytes::Buf;
    use lore_proto::lore::repository::v1 as repository;
    use prost::Message;
    let request = rpc_request(
        "/lore.repository.v1.RepositoryService/RepositoryGet",
        repository::RepositoryGetRequest {
            query: Some(repository::repository_get_request::Query::Name(REPO.into())),
        },
    );
    let response = app.clone().oneshot(request).await.unwrap();
    let mut frame = to_bytes(response.into_body(), 65536).await.unwrap();
    assert_eq!(frame.get_u8(), 0);
    let len = frame.get_u32();
    repository::RepositoryGetResponse::decode(frame.split_to(len as usize))
        .unwrap()
        .repository
        .unwrap()
}

async fn default_branch(app: &Router) -> lore_proto::lore::model::v1::Branch {
    use bytes::Buf;
    use lore_proto::lore::revision::v1 as revision;
    use prost::Message;
    let record = repository_record(app).await;
    let mut frame = revision_rpc(
        app,
        "BranchGet",
        revision::BranchGetRequest {
            query: Some(revision::branch_get_request::Query::Id(
                record.default_branch_id.clone(),
            )),
        },
    )
    .await;
    assert!(!frame.is_empty(), "the advertised branch must exist");
    assert_eq!(frame.get_u8(), 0);
    let len = frame.get_u32();
    let branch = revision::BranchGetResponse::decode(frame.split_to(len as usize))
        .unwrap()
        .branch
        .unwrap();
    assert_eq!(branch.name, record.default_branch_name);
    assert_eq!(branch.id, record.default_branch_id);
    branch
}

#[tokio::test]
async fn restore_republishes_stored_head() {
    restore_branch(false, false).await;
}

#[tokio::test]
async fn restore_rechecks_an_unreadable_latest_revision() {
    restore_branch(false, true).await;
}

#[tokio::test]
async fn restore_repairs_missing_inherited_pointer() {
    restore_branch(true, false).await;
}

async fn restore_branch(partial: bool, fail_latest: bool) {
    use bytes::Buf;
    use lore_proto::lore::revision::v1 as revision;
    use prost::Message;
    with_repository(async |app, data, repo, branch| {
        let rev = unpushed(repo.clone(), branch, 3, false).await;
        let stack = vec![lore_proto::lore::model::v1::BranchPoint {
            branch_id: branch.into(),
            revision_signature: rev.into(),
        }];
        let (id, created) = create_branch(&app, "child", stack.clone()).await;
        assert!(!created.is_empty());
        assert!(
            !revision_rpc(
                &app,
                "BranchDelete",
                revision::BranchDeleteRequest { id: id.into() }
            )
            .await
            .is_empty()
        );
        let key = format!("file:{rev}:{}", sha(b"file"));
        assert!(data.lock().unwrap().state.remove(&key).is_some());
        if partial {
            lore_server::grpc::handlers::branch_push::try_store_latest(
                repo.clone(),
                id,
                rev,
                Default::default(),
            )
            .await
            .unwrap();
        }
        let request = revision::BranchCreateRequest {
            id: id.into(),
            name: "child".into(),
            category: lore_revision::branch::default_category().into(),
            stack: if partial { stack } else { vec![] },
            ..Default::default()
        };
        // Ignore latest lookups during name resolution before the restore writes.
        data.lock().unwrap().keys.clear();
        data.lock().unwrap().fail_latest = fail_latest;
        let mut frame = revision_rpc(&app, "BranchCreate", request.clone()).await;
        assert!(!data.lock().unwrap().fail_latest);
        assert!(!frame.is_empty());
        assert_eq!(frame.get_u8(), 0);
        let len = frame.get_u32();
        let restored = revision::BranchCreateResponse::decode(frame.split_to(len as usize))
            .unwrap()
            .branch
            .unwrap();
        assert_eq!(restored.latest, Bytes::from(rev));
        assert_eq!(
            lore_revision::branch::load_latest(repo.clone(), id)
                .await
                .unwrap(),
            rev
        );
        assert!(data.lock().unwrap().state.remove(&key).is_some());
        let retry = rpc_request(
            "/lore.revision.v1.RevisionService/BranchCreate",
            request.clone(),
        );
        let response = app.clone().oneshot(retry).await.unwrap();
        assert_eq!(response.headers()["grpc-status"], "6");
        assert!(data.lock().unwrap().state.contains_key(&key));
        assert_eq!(
            post(&app, "list", json!({"ref":"child"})).await[0]["size"],
            3
        );
        if partial {
            let advanced = unpushed(repo.clone(), branch, 3, false).await;
            lore_server::grpc::handlers::branch_push::try_store_latest(repo, id, rev, advanced)
                .await
                .unwrap();
            let retry = rpc_request("/lore.revision.v1.RevisionService/BranchCreate", request);
            let response = app.oneshot(retry).await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "6");
            assert!(
                data.lock()
                    .unwrap()
                    .state
                    .contains_key(&format!("file:{advanced}:{}", sha(b"file")))
            );
        }
    })
    .await;
}
