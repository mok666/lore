// SPDX-License-Identifier: MIT
//! Single-repository listener for an isolated container behind a trusted authentication proxy.
mod files;
mod rpc;
mod store;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::Request;
use axum::extract::State;
use axum::response::Response;
use axum::routing::get;
use axum::routing::post;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use http::HeaderMap;
use http::HeaderValue;
use http::StatusCode;
use lore_base::types::Hash;
use lore_base::types::Partition;
use store::Store;

type Result<T> = std::result::Result<T, StatusCode>;
// Do not propagate upstream diagnostics or request data across the delegation boundary.
fn unavailable<E>(_: E) -> StatusCode {
    FAILED
}
fn malformed<E>(_: E) -> StatusCode {
    BAD
}
const DENIED: StatusCode = StatusCode::FORBIDDEN;
const BAD: StatusCode = StatusCode::BAD_REQUEST;
const FAILED: StatusCode = StatusCode::BAD_GATEWAY;

#[derive(Clone)]
struct Gateway {
    repo: String,
    partition: Partition,
    url: String,
    client: reqwest::Client,
}

pub fn run(repo: String, url: String) -> anyhow::Result<()> {
    let port = std::env::var("LORE_EDGE_PORT")
        .unwrap_or_else(|_| "41339".into())
        .parse::<u16>()?;
    let app = router(repo, url)?;
    lore_base::runtime::serving_runtime(None).block_on(async move {
        let listener =
            tokio::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, port)).await?;
        axum::serve(listener, app).await?;
        Ok(())
    })
}

pub fn router(repo: String, url: String) -> anyhow::Result<Router> {
    let endpoint = reqwest::Url::parse(&url)?;
    anyhow::ensure!(
        matches!(endpoint.scheme(), "http" | "https")
            && endpoint.host().is_some()
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.path() == "/"
            && endpoint.query().is_none()
            && endpoint.fragment().is_none(),
        "Invalid edge store origin"
    );
    anyhow::ensure!(
        !repo.is_empty()
            && repo.len() <= 256
            && repo.trim() == repo
            && !repo.contains([',', '/', '\\']),
        "Invalid edge repository"
    );
    let partition = uuid::Uuid::parse_str(&repo).map_or_else(
        |_invalid_uuid| Partition::from(&Hash::hash_buffer(repo.as_bytes()).data()[..16]),
        Partition::from,
    );
    anyhow::ensure!(!partition.is_zero(), "Invalid edge partition");
    let gateway = Gateway {
        repo,
        partition,
        url: url.trim_end_matches('/').to_string(),
        client: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?,
    };
    Ok(Router::new()
        .route("/ready", get(|| async { StatusCode::NO_CONTENT }))
        .route("/{*path}", post(dispatch))
        .with_state(gateway))
}

fn single<'a>(headers: &'a HeaderMap, key: &str) -> Result<&'a str> {
    let mut values = headers.get_all(key).iter();
    let value = values
        .next()
        .ok_or(DENIED)?
        .to_str()
        .map_err(|_source| DENIED)?;
    if values.next().is_some() || value.trim() != value || value.is_empty() || value.contains(',') {
        return Err(DENIED);
    }
    Ok(value)
}

async fn dispatch(State(g): State<Gateway>, mut req: Request) -> Result<Response> {
    let h = req.headers();
    if single(h, "x-lore-repo")? != g.repo {
        return Err(DENIED);
    }
    let actor = single(h, "x-lore-actor")?.to_owned();
    if actor.len() > 256 {
        return Err(DENIED);
    }
    let mut call = HeaderValue::from_str(single(h, "x-lore-call")?).map_err(|_source| DENIED)?;
    call.set_sensitive(true);
    for key in ["urc-repository-id-bin", "lore-partition-bin"] {
        if h.contains_key(key) {
            let value = single(h, key)?;
            let id = STANDARD
                .decode(value)
                .or_else(|_| STANDARD_NO_PAD.decode(value))
                .map_err(|_source| DENIED)?;
            if id != g.partition.data() {
                return Err(DENIED);
            }
        }
    }
    let store = Arc::new(Store {
        partition: g.partition,
        client: g.client,
        url: g.url,
        call,
        actor,
    });
    req.headers_mut().remove("x-lore-call");
    let execution =
        crate::util::setup_execution(module_path!(), String::new(), store.actor.clone());
    lore_base::runtime::LORE_CONTEXT
        .scope(execution, async move {
            if req.uri().path().starts_with("/edge/") {
                return files::dispatch(store, req).await;
            }
            if !matches!(
                single(req.headers(), "content-type")?,
                "application/grpc-web" | "application/grpc-web+proto"
            ) {
                return Err(BAD);
            }
            req.headers_mut().insert(
                "lore-partition-bin",
                HeaderValue::from_str(&STANDARD_NO_PAD.encode(g.partition.data()))
                    .map_err(malformed)?,
            );
            req.extensions_mut()
                .insert(crate::auth::jwt::AuthorizationToken {
                    user_id: store.actor.clone(),
                    ..Default::default()
                });
            if req.uri().path() == "/lore.revision.v1.RevisionService/BranchPush" {
                req.extensions_mut().insert(Publisher(store.clone()));
            }
            rpc::dispatch(store, &g.repo, req).await
        })
        .await
}

#[derive(Clone)]
pub(crate) struct Publisher(Arc<Store>);

impl Publisher {
    pub(crate) async fn publish(self, revision: Hash) -> std::result::Result<(), tonic::Status> {
        files::index(self.0, revision, None)
            .await
            .map(|_| ())
            .map_err(|_source| tonic::Status::unavailable("Could not publish the revision index"))
    }
}
