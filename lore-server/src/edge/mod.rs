// Copyright 2026 Lore contributors
// SPDX-License-Identifier: MIT
//! Single-repository listener for an isolated container behind a trusted authentication proxy.
mod files;
mod progress;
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
    receivers: Arc<tokio::sync::Semaphore>,
    assemblies: Arc<tokio::sync::Semaphore>,
    revisions: Arc<crate::grpc::revision::v1::service::LoreRevisionV1Service>,
}

pub fn run(repo: String, url: String) -> anyhow::Result<()> {
    let port = std::env::var("LORE_EDGE_PORT")
        .unwrap_or_else(|_| "41339".into())
        .parse::<u16>()?;
    // Only fixed lifecycle events are enabled. Never enable HTTP header tracing.
    tracing_subscriber::fmt()
        .with_env_filter("lore_server::edge=info")
        .try_init()
        .map_err(|_error| anyhow::anyhow!("Could not initialize edge logging"))?;
    let _serving = lore_base::runtime::serving_runtime(None);
    let result = lore_base::runtime::net_runtime().block_on(async move {
        let app = router(repo, url)?.layer(crate::util::core_hop::CoreHopLayer);
        let listener =
            tokio::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, port)).await?;
        tracing::info!("Edge listener ready");
        let shutdown = async {
            let (tx, _rx) = tokio::sync::watch::channel(false);
            if crate::server::listen_for_termination(tx).await.is_err() {
                tracing::error!("Could not listen for termination");
            }
        };
        serve(listener, app, shutdown, Duration::from_secs(30)).await
    });
    lore_base::runtime::runtime_shutdown_timeout(Duration::from_secs(30));
    result
}

/// Drain in-flight calls until the deadline, including peers stalled mid-request.
#[lore_macro::test_pub]
async fn serve(
    listener: tokio::net::TcpListener,
    app: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
    grace: Duration,
) -> anyhow::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let server = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown.await;
            tracing::info!("Draining edge listener");
            let _ = tx.send(());
        })
        .into_future();
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => result?,
        _ = rx => tokio::time::timeout(grace,server).await??,
    }
    Ok(())
}

#[lore_macro::test_pub]
fn publishable(node: &lore_revision::node::Node) -> bool {
    !node.is_link()
        && !node
            .ext_flags()
            .contains(lore_revision::node::NodeExtFlags::Symlink)
}

#[cfg(feature = "test-util")]
pub fn test_stores(
    url: String,
    partition: Partition,
) -> (
    Arc<dyn lore_storage::ImmutableStore>,
    Arc<dyn lore_storage::MutableStore>,
) {
    let store = Arc::new(Store {
        uncertain_claim: None,
        url,
        partition,
        client: client().unwrap(),
        actor: "writer".into(),
        call: Some(HeaderValue::from_static("temporary")),
    });
    (store.clone(), store)
}

#[lore_macro::test_pub]
fn router(repo: String, url: String) -> anyhow::Result<Router> {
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
    let client = client()?;
    // The prototype has no delegation. Each RPC binds both stores to its own handle.
    let unbound = Arc::new(Store {
        uncertain_claim: None,
        partition,
        client: client.clone(),
        url: url.clone(),
        actor: String::new(),
        call: None,
    });
    let gateway = Gateway {
        receivers: Arc::new(tokio::sync::Semaphore::new(3)),
        assemblies: Arc::new(tokio::sync::Semaphore::new(2)),
        revisions: Arc::new(rpc::revisions(unbound)?),
        repo,
        partition,
        url: url.trim_end_matches('/').to_string(),
        client,
    };
    Ok(Router::new()
        .route("/ready", get(|| async { StatusCode::NO_CONTENT }))
        .route("/{*path}", post(dispatch))
        .with_state(gateway))
}
fn client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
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
    if call.len() > 4096 {
        return Err(BAD);
    }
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
        uncertain_claim: (req.uri().path()
            == "/lore.repository.v1.RepositoryService/RepositoryCreate")
            .then(Default::default),
        partition: g.partition,
        client: g.client,
        url: g.url,
        call: Some(call),
        actor,
    });
    req.headers_mut().remove("x-lore-call");
    let execution =
        crate::util::setup_execution(module_path!(), String::new(), store.actor.clone());
    lore_base::runtime::LORE_CONTEXT
        .scope(execution, async move {
            if req.uri().path().starts_with("/edge/") {
                return files::dispatch(store, req, &g.receivers, &g.assemblies).await;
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
            if matches!(
                req.uri().path(),
                "/lore.revision.v1.RevisionService/BranchPush"
                    | "/lore.revision.v1.RevisionService/BranchCreate"
            ) {
                req.extensions_mut().insert(Publisher(store.clone()));
            }
            rpc::dispatch(store, &g.repo, &g.revisions, req).await
        })
        .await
}

#[derive(Clone)]
pub(crate) struct Publisher(Arc<Store>);

impl Publisher {
    pub(crate) async fn recover_branch(
        &self,
        id: lore_base::types::Context,
        name: &str,
        inherited: Option<&lore_base::types::BranchPoint>,
    ) -> std::result::Result<Option<Hash>, tonic::Status> {
        let repo = files::repo(&self.0);
        let error = |_| tonic::Status::unavailable("Could not read the created branch");
        match lore_revision::branch::load_name_to_id_local(repo.clone(), name).await {
            Ok(registered) if registered == id => (),
            Ok(_) => return Ok(None),
            Err(e) if e.is_branch_not_found() => return Ok(None),
            Err(e) => return Err(error(e)),
        }
        let metadata = lore_revision::branch::metadata_local(repo.clone(), id)
            .await
            .map_err(error)?;
        if lore_revision::branch::leaves_name(&metadata, name) {
            return Ok(None);
        }
        let latest = lore_revision::branch::load_latest(repo.clone(), id)
            .await
            .map_err(error)?;
        // A restored branch may have advanced beyond its original branch point.
        if !latest.is_zero() {
            return Ok(Some(latest));
        }
        let Some(inherited) = inherited else {
            return Ok(Some(latest));
        };
        if lore_revision::branch::creator(&metadata).ok() != Some(self.0.actor.as_str())
            || !lore_revision::branch::stack(&metadata)
                .first()
                .is_some_and(|point| {
                    point.branch == inherited.branch && point.revision == inherited.revision
                })
        {
            return Ok(None);
        }
        lore_revision::branch::store_synced_latest(&repo, id, latest, inherited.revision)
            .await
            .map_err(error)?;
        Ok(Some(inherited.revision))
    }

    pub(crate) async fn validate(&self, revision: Hash) -> std::result::Result<(), tonic::Status> {
        files::index(self.0.clone(), revision, files::Walk::Validate)
            .await
            .map(|_| ())
            .map_err(|status| {
                if status == DENIED {
                    tonic::Status::permission_denied("Links cannot be published")
                } else {
                    tonic::Status::unavailable("Could not validate the revision")
                }
            })
    }

    pub(crate) async fn publish(self, revision: Hash) -> std::result::Result<(), tonic::Status> {
        files::index(self.0, revision, files::Walk::Publish)
            .await
            .map(|_| ())
            .map_err(|_source| tonic::Status::unavailable("Could not publish the revision index"))
    }
}
