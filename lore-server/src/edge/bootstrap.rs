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
use lore_revision::repository;
use lore_revision::repository::RepositoryContext;
use lore_revision::repository::RepositoryMetadata;
use serde_json::Value;
use serde_json::json;

use super::BAD;
use super::FAILED;
use super::Result;
use super::Store;
use super::unavailable;
use crate::grpc::get_write_token;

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
    let created = lore_revision::util::time::timestamp();
    let (id, new_branch) = ensure_main(&repo, &s.actor, created).await?;
    let (hash, new_metadata) = match repository::metadata_hash(repo.clone()).await {
        Ok(hash) => (hash, false),
        Err(e) if e.is_address_not_found() => {
            let metadata = RepositoryMetadata {
                name: name.into(),
                default_branch: id,
                default_branch_name: MAIN.into(),
                creator: s.actor.clone(),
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
                (hash, true)
            } else {
                (
                    repository::metadata_hash(repo).await.map_err(unavailable)?,
                    false,
                )
            }
        }
        Err(_) => return Err(FAILED),
    };
    Ok(Json(json!({
        "initialized": new_branch || new_metadata,
        "default_branch": hex::encode(id.data()),
        "metadata": hex::encode(hash.data()),
    }))
    .into_response())
}

async fn ensure_main(
    repo: &Arc<RepositoryContext>,
    actor: &str,
    created: u64,
) -> Result<(Context, bool)> {
    let id = lore_storage::hash::hash_slice(MAIN.as_bytes()).to_context();
    match branch::load_name_to_id_local(repo.clone(), MAIN).await {
        Ok(mapped) => match super::files::live_metadata(repo, mapped, MAIN).await {
            Ok(_) => return Ok((mapped, false)),
            // Losing the name claim reply can roll back the metadata while leaving
            // our ID mapped. Only retry creation if the metadata key itself is absent.
            Err(super::files::CONFLICT) if mapped == id => {
                match branch::metadata_hash(repo.clone(), id).await {
                    Err(e) if e.is_branch_not_found() => (),
                    Err(_) => return Err(FAILED),
                    Ok(_) => return Err(super::files::CONFLICT),
                }
            }
            Err(error) => return Err(error),
        },
        Err(e) if e.is_branch_not_found() => (),
        Err(_) => return Err(FAILED),
    }
    match branch::create(
        repo.clone(),
        &get_write_token(),
        id,
        MAIN,
        branch::default_category(),
        actor,
        created,
        vec![],
        false,
        false,
    )
    .await
    {
        Ok(id) => return Ok((id, true)),
        Err(e) if e.is_branch_already_exists() => (),
        Err(_) => return Err(FAILED),
    }
    // A competing create can hold the deterministic ID before it claims the name.
    for attempt in 0..=8 {
        match branch::load_name_to_id_local(repo.clone(), MAIN).await {
            Ok(id) => {
                super::files::live_metadata(repo, id, MAIN).await?;
                return Ok((id, false));
            }
            Err(e) if e.is_branch_not_found() && attempt < 8 => {
                tokio::time::sleep(Duration::from_millis(1 << attempt)).await;
            }
            Err(e) if e.is_branch_not_found() => break,
            Err(_) => return Err(FAILED),
        }
    }
    Err(super::files::CONFLICT)
}
