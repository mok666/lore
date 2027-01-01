// Copyright 2026 Lore contributors
// SPDX-License-Identifier: MIT
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::to_bytes;
use axum::extract::Request;
use axum::response::IntoResponse;
use axum::response::Response;
use http::StatusCode;
use lore_base::types::Context;
use lore_base::types::Hash;
use lore_revision::branch;
use lore_revision::branch::DEFAULT_DEFAULT_NAME as MAIN;
use lore_revision::metadata::Metadata;
use lore_revision::repository;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryMetadata;
use serde_json::Value;
use serde_json::json;

use super::BAD;
use super::FAILED;
use super::Result;
use super::Store;
use super::files::CONFLICT;
use super::unavailable;

pub(super) async fn bootstrap(s: &Arc<Store>, name: &str, req: Request) -> Result<Response> {
    let body = tokio::time::timeout(Duration::from_secs(60), to_bytes(req.into_body(), 1024))
        .await
        .map_err(|_elapsed| StatusCode::REQUEST_TIMEOUT)?
        .map_err(super::malformed)?;
    if !body.is_empty()
        && !matches!(serde_json::from_slice(&body), Ok(Value::Object(fields)) if fields.is_empty())
    {
        return Err(BAD);
    }
    drop(body);
    let repo = super::files::repo(s);
    let (id, hash, initialized) = match repository::metadata_hash(repo.clone()).await {
        Ok(hash) => (validated_default(&repo, name, hash).await?, hash, false),
        Err(e) if e.is_address_not_found() => initialize(&repo, name, s).await?,
        Err(_) => return Err(FAILED),
    };
    Ok(Json(json!({
        "initialized": initialized,
        "default_branch": hex::encode(id.data()),
        "metadata": hex::encode(hash.data()),
    }))
    .into_response())
}

// Clone follows the ID in the blob. Discovery must advertise the same live branch.
async fn validated_default(
    repo: &Arc<RepositoryContext>,
    name: &str,
    hash: Hash,
) -> Result<Context> {
    let (metadata, branch) = tokio::join!(
        repository::metadata(repo.clone(), hash),
        super::rpc::default_branch(repo)
    );
    let metadata = metadata.map_err(unavailable)?;
    let (id, branch_name) = branch?;
    if metadata.name != name
        || metadata.default_branch.data() != id.as_ref()
        || metadata.default_branch_name != branch_name
    {
        return Err(CONFLICT);
    }
    Ok(metadata.default_branch)
}

async fn initialize(
    repo: &Arc<RepositoryContext>,
    name: &str,
    store: &Store,
) -> Result<(Context, Hash, bool)> {
    let created = lore_revision::util::time::timestamp();
    let (id, branch_name, new_branch) = ensure_main(repo, store, created).await?;
    let metadata = RepositoryMetadata {
        name: name.into(),
        default_branch: id,
        default_branch_name: branch_name,
        creator: store.actor.clone(),
        created,
        ..Default::default()
    };
    let hash = repository::metadata_store(repo.clone(), metadata)
        .await
        .map_err(unavailable)?;
    let held = repository::metadata_swap_hash(repo.clone(), Hash::default(), hash)
        .await
        .map_err(unavailable)?;
    if held.is_zero() {
        return Ok((id, hash, true));
    }
    Ok((validated_default(repo, name, held).await?, held, new_branch))
}

enum Main {
    Live(Context, String),
    Vacant { expected: Context },
}

async fn mapped_main(repo: &Arc<RepositoryContext>) -> Result<Main> {
    let id = match branch::load_name_to_id_local(repo.clone(), MAIN).await {
        Ok(id) => id,
        Err(e) if e.is_branch_not_found() => {
            return Ok(Main::Vacant {
                expected: Context::default(),
            });
        }
        Err(_) => return Err(FAILED),
    };
    let metadata = match super::files::live_metadata_if_present(repo, id, MAIN).await? {
        Some(metadata) => metadata,
        // Older servers could leave just the mapping after a lost claim reply.
        None if id == main_id() => return Ok(Main::Vacant { expected: id }),
        None => return Err(CONFLICT),
    };
    // Only a root branch is protected from deletion before the repository
    // pointer exists. A child can have an archive already in flight.
    if !branch::stack(&metadata).is_empty() || branch::holds_pending_name(&metadata) {
        return Err(CONFLICT);
    }
    Ok(Main::Live(
        id,
        branch::name(&metadata).map_err(unavailable)?.into(),
    ))
}

fn main_id() -> Context {
    lore_storage::hash::hash_slice(MAIN.as_bytes()).to_context()
}

async fn ensure_main(
    repo: &Arc<RepositoryContext>,
    store: &Store,
    created: u64,
) -> Result<(Context, String, bool)> {
    let expected = match mapped_main(repo).await? {
        Main::Live(id, name) => return Ok((id, name, false)),
        Main::Vacant { expected } => expected,
    };
    // A create that saw the missing metadata can still swap the stale ID
    // away. Change the mapping in the same CAS as an ordinary create. Use
    // a stable ID outside the branch name space so retries can reuse it.
    let id = if expected.is_zero() {
        main_id()
    } else {
        lore_storage::hash::hash_slice(b"edge/bootstrap\xffmain").to_context()
    };
    // Neither the old ID nor its replacement may have an existing history.
    let keys = [id, expected]
        .into_iter()
        .filter(|id| !id.is_zero())
        .map(|id| branch::mutable_key(repo.salt(), branch::LATEST, repo.id, id).0);
    if store
        .contains_any(lore_storage::KeyType::BranchLatestPointer, keys)
        .await
        .map_err(unavailable)?
    {
        return Err(CONFLICT);
    }
    let mut metadata = Metadata::new();
    branch::metadata_populate(
        &mut metadata,
        id,
        MAIN,
        branch::default_category(),
        &store.actor,
        created,
        vec![],
    )
    .map_err(unavailable)?;
    let hash = metadata
        .serialize(repo.clone())
        .await
        .map_err(unavailable)?;
    let held = branch::mutable_try_store(repo.clone(), branch::METADATA, id, Hash::default(), hash)
        .await
        .map_err(unavailable)?;
    if !held.is_zero() {
        // A concurrent or interrupted create can have stored metadata before the name.
        let existing = super::files::live_metadata(repo, id, MAIN).await?;
        if branch::id(&existing).map_err(unavailable)? != id
            || branch::name(&existing).map_err(unavailable)? != MAIN
            || branch::holds_pending_name(&existing)
            || !branch::stack(&existing).is_empty()
        {
            return Err(CONFLICT);
        }
    }
    if let Err(error) = branch::claim_name(repo.clone(), MAIN, expected, id).await {
        // Only a definite refusal permits rollback. A lost reply can follow a
        // successful claim that a second bootstrap has already published.
        if error.is_branch_already_exists() && held.is_zero() {
            branch::mutable_try_store(repo.clone(), branch::METADATA, id, hash, Hash::default())
                .await
                .map_err(unavailable)?;
        }
        let Main::Live(owner, name) = mapped_main(repo).await? else {
            return Err(FAILED);
        };
        return Ok((owner, name, owner == id && held.is_zero()));
    }
    Ok((id, MAIN.into(), held.is_zero()))
}
