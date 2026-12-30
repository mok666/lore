// SPDX-License-Identifier: MIT
use std::sync::Arc;

use axum::Json;
use axum::body::to_bytes;
use axum::extract::Request;
use axum::response::IntoResponse;
use axum::response::Response;
use bytes::Bytes;
use http::StatusCode;
use lore_base::types::Address;
use lore_base::types::BranchPoint;
use lore_base::types::Context;
use lore_base::types::FragmentFlags;
use lore_base::types::FragmentReference;
use lore_base::types::Hash;
use lore_base::types::TypedBytes;
use lore_revision::branch;
use lore_revision::commit::commit_in_memory_revision;
use lore_revision::immutable;
use lore_revision::metadata::CREATED_BY;
use lore_revision::metadata::Metadata;
use lore_revision::node::Node;
use lore_revision::node::NodeFlags;
use lore_revision::node::ROOT_NODE;
use lore_revision::repository::RepositoryContext;
use lore_revision::state::Content;
use lore_revision::state::State;
use lore_storage::ImmutableStore;
use lore_storage::WriteOptions;
use lore_storage::hash::hash_string;
use serde_json::Value;
use serde_json::json;

use super::BAD;
use super::FAILED;
use super::Result;
use super::Store;
use super::store::LIMIT;
use super::store::sha;
use crate::grpc::get_write_token;

const CONFLICT: StatusCode = StatusCode::CONFLICT;
const LARGE: StatusCode = StatusCode::PAYLOAD_TOO_LARGE;
const EDIT: &str = "artifact/edit";

fn field<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str().ok_or(BAD)
}
fn path(v: &Value) -> Result<&str> {
    let p = field(v, "path")?;
    if p.len() > 1024
        || p.contains('\\')
        || p.chars().any(char::is_control)
        || p.split('/').any(|c| matches!(c, "" | "." | ".."))
    {
        return Err(BAD);
    }
    Ok(p)
}
pub(super) fn repo(s: &Arc<Store>) -> Arc<RepositoryContext> {
    let id = s.partition;
    Arc::new(RepositoryContext::new_server_context(
        s.clone(),
        s.clone(),
        id,
        Arc::new(move |other| other == id),
    ))
}

async fn head(r: &Arc<RepositoryContext>, name: &str) -> Result<Option<(Context, Hash)>> {
    let id = match branch::load_name_to_id_local(r.clone(), name).await {
        Ok(id) => id,
        Err(e) if e.is_branch_not_found() => return Ok(None),
        Err(_) => return Err(FAILED),
    };
    match branch::load_latest(r.clone(), id).await {
        Ok(rev) => Ok(Some((id, rev))),
        Err(e) if e.is_branch_not_found() => Ok(None),
        Err(_) => Err(FAILED),
    }
}

async fn tree(r: &Arc<RepositoryContext>, rev: Hash) -> Result<Arc<State>> {
    if rev.is_zero() {
        return Ok(State::new());
    }
    State::deserialize(r.clone(), rev)
        .await
        .map_err(super::unavailable)
}

async fn publish(s: &Arc<Store>, rev: Hash, path: &str, address: Address, size: u64) -> Result<()> {
    let key = format!("file:{rev}:{}", sha(path.as_bytes()));
    let mut stack = vec![(address, 0u64, 0u8)];
    let mut count = 0u64;
    let mut offset = 0u64;
    let mut hash = blake3::Hasher::new();
    while let Some((a, start, depth)) = stack.pop() {
        if depth > 16 || start != offset {
            return Err(FAILED);
        }
        let data = s
            .clone()
            .get(s.partition, a)
            .await
            .map_err(super::unavailable)?;
        let f = data.fragment;
        let payload = data.payload.ok_or(FAILED)?;
        if f.flags & FragmentFlags::PayloadFragmented != 0 {
            if payload.is_empty() || !payload.len().is_multiple_of(size_of::<FragmentReference>()) {
                return Err(FAILED);
            }
            let aligned = payload.to_aligned::<FragmentReference>();
            for child in aligned.as_type_slice::<FragmentReference>().iter().rev() {
                stack.push((
                    Address {
                        context: a.context,
                        hash: child.hash,
                    },
                    start.checked_add(child.offset_content).ok_or(FAILED)?,
                    depth + 1,
                ));
            }
            continue;
        }
        if f.size_content > 256 << 10 {
            return Err(FAILED);
        }
        if f.size_content == 0 {
            continue;
        }
        let plain = if f.flags & FragmentFlags::PayloadCompressed != 0 {
            lore_storage::decompress(f, &payload)
                .map_err(super::unavailable)?
                .1
                .freeze()
        } else {
            payload.clone()
        };
        if plain.len() as u64 != f.size_content || Hash::hash_buffer(&plain) != a.hash {
            return Err(FAILED);
        }
        hash.update(&plain);
        let leaf = json!({"offset":offset,"size":f.size_content,"sha256":sha(&payload),"hash":a.hash,"meta":format!("{:x}:{}:{}",f.flags,f.size_payload,f.size_content)});
        if !s
            .insert(&format!("{key}:{count}"), &leaf)
            .await
            .map_err(super::unavailable)?
        {
            return Err(CONFLICT);
        }
        count += 1;
        offset += f.size_content;
    }
    if offset != size {
        return Err(FAILED);
    }
    let summary = json!({"hash":hash.finalize().to_hex().to_string(),"size":size,"count":count});
    if !s.insert(&key, &summary).await.map_err(super::unavailable)? {
        return Err(CONFLICT);
    }
    Ok(())
}

pub(super) async fn index(s: Arc<Store>, rev: Hash, cursor: Option<&str>) -> Result<Vec<Value>> {
    let r = repo(&s);
    let state = tree(&r, rev).await?;
    let mut pending = vec![ROOT_NODE];
    let mut rows = Vec::new();
    while let Some(parent) = pending.pop() {
        for id in state
            .node_children(r.clone(), parent)
            .await
            .map_err(super::unavailable)?
        {
            let node = state
                .node(r.clone(), id)
                .await
                .map_err(super::unavailable)?;
            if node.is_deleted() {
                continue;
            }
            if node.is_link() {
                return Err(super::DENIED);
            }
            if node.is_directory() {
                pending.push(id);
                continue;
            }
            let path = state
                .node_path(r.clone(), id)
                .await
                .map_err(super::unavailable)?;
            if cursor.is_some_and(|c| path.as_str() <= c) {
                continue;
            }
            if cursor.is_none() {
                publish(&s, rev, &path, node.address, node.size).await?;
            } else {
                let file = s
                    .state(&format!("file:{rev}:{}", sha(path.as_bytes())))
                    .await
                    .map_err(super::unavailable)?;
                if file.is_null() {
                    return Err(FAILED);
                }
                rows.push(json!({"rev":rev,"path":path,"size":node.size,"hash":file["hash"]}));
            }
        }
    }
    rows.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    rows.truncate(100);
    Ok(rows)
}

async fn commit(
    s: Arc<Store>,
    path: &str,
    expected: Hash,
    bytes: Bytes,
    diagram: bool,
) -> Result<Hash> {
    let r = repo(&s);
    let main = head(&r, "main")
        .await?
        .unwrap_or((Context::from(s.partition), Hash::default()));
    let edit = head(&r, EDIT).await?;
    let parent = edit.unwrap_or(main).1;
    if !diagram && parent != expected {
        return Err(CONFLICT);
    }
    let state = tree(&r, parent).await?;
    if diagram {
        let file = s
            .state(&format!("file:{parent}:{}", sha(path.as_bytes())))
            .await
            .map_err(super::unavailable)?;
        if file.is_null() {
            return Err(StatusCode::NOT_FOUND);
        }
        if file["hash"] != expected.to_string() {
            return Err(CONFLICT);
        }
    }
    let token = get_write_token();
    let branch = if let Some((id, _)) = edit {
        id
    } else {
        let id = Context::from(uuid::Uuid::new_v4());
        let stack = if parent.is_zero() {
            vec![]
        } else {
            vec![BranchPoint {
                branch: main.0,
                revision: parent,
            }]
        };
        branch::create(
            r.clone(),
            &token,
            id,
            EDIT,
            branch::default_category(),
            &s.actor,
            lore_revision::util::time::timestamp(),
            stack,
            false,
            false,
        )
        .await
        .map_err(|_source| CONFLICT)?;
        id
    };
    let mut dir = ROOT_NODE;
    let mut segments = path.split('/').peekable();
    while let Some(name) = segments.next() {
        let name_hash = hash_string(name);
        let existing = state
            .find_live_subnode_if_present(r.clone(), dir, name_hash)
            .await
            .map_err(super::unavailable)?;
        if segments.peek().is_some() {
            dir = if let Some((id, _)) = existing {
                if !state
                    .node(r.clone(), id)
                    .await
                    .map_err(super::unavailable)?
                    .is_directory()
                {
                    return Err(CONFLICT);
                }
                id
            } else {
                state
                    .node_add_staged(
                        r.clone(),
                        dir,
                        Node {
                            name_hash,
                            ..Default::default()
                        },
                        name,
                    )
                    .await
                    .map_err(super::unavailable)?
            };
            continue;
        }
        let size = bytes.len() as u64;
        let context = if let Some((id, _)) = existing {
            let node = state
                .node(r.clone(), id)
                .await
                .map_err(super::unavailable)?;
            if !node.is_file() {
                return Err(CONFLICT);
            }
            node.address.context
        } else {
            Context::from(uuid::Uuid::new_v4())
        };
        let address = immutable::write(r.clone(), context, bytes.clone(), WriteOptions::default())
            .await
            .map_err(super::unavailable)?;
        if let Some((id, _)) = existing {
            state
                .node_modify_staged(
                    &r,
                    id,
                    &Content {
                        address,
                        size,
                        mode: 0o644,
                    },
                )
                .await
                .map_err(super::unavailable)?;
        } else {
            state
                .node_add_staged(
                    r.clone(),
                    dir,
                    Node {
                        flags: NodeFlags::File.bits(),
                        name_hash,
                        mode: 0o644,
                        size,
                        address,
                        ..Default::default()
                    },
                    name,
                )
                .await
                .map_err(super::unavailable)?;
        }
    }
    let mut metadata = Metadata::new();
    metadata.set_branch(branch).map_err(super::unavailable)?;
    metadata
        .set_timestamp(lore_revision::util::time::timestamp())
        .map_err(super::unavailable)?;
    metadata
        .set_string(CREATED_BY, &s.actor)
        .map_err(super::unavailable)?;
    commit_in_memory_revision(r, &token, state, metadata, parent, Hash::default(), branch)
        .await
        .map_err(|_source| CONFLICT)
}

pub(super) async fn dispatch(s: Arc<Store>, req: Request) -> Result<Response> {
    let op = req.uri().path().to_owned();
    let body = to_bytes(req.into_body(), 8 << 20)
        .await
        .map_err(|_source| LARGE)?;
    let v: Value = serde_json::from_slice(&body).map_err(super::malformed)?;
    if op == "/edge/list" {
        let name = field(&v, "ref")?;
        let (_, rev) = head(&repo(&s), name).await?.ok_or(StatusCode::NOT_FOUND)?;
        return Ok(
            Json(index(s, rev, Some(v["cursor"].as_str().unwrap_or_default())).await?)
                .into_response(),
        );
    }
    if op == "/edge/drawio" {
        let p = path(&v)?;
        let content = field(&v, "content")?;
        if content.len() > 4 << 20 {
            return Err(LARGE);
        }
        let base = field(&v, "base")?.parse().map_err(super::malformed)?;
        let hash = Hash::hash_buffer(content.as_bytes());
        let operation = sha(json!([s.actor, p, base, hash]).to_string().as_bytes());
        let key = format!("state:diagram:{operation}");
        let saved = s.state(&key).await.map_err(super::unavailable)?;
        let rev = if let Some(previous) = saved.as_str() {
            let previous = previous.parse().map_err(super::unavailable)?;
            if head(&repo(&s), EDIT).await?.map(|(_, tip)| tip) != Some(previous) {
                return Err(CONFLICT);
            }
            previous
        } else {
            let rev = commit(
                s.clone(),
                p,
                base,
                Bytes::copy_from_slice(content.as_bytes()),
                true,
            )
            .await?;
            if !s
                .insert(&key, &json!(rev))
                .await
                .map_err(super::unavailable)?
            {
                return Err(CONFLICT);
            }
            rev
        };
        index(s, rev, None).await?;
        return Ok((
            [("x-lore-revision", rev.to_string())],
            Json(json!({"base":hash,"ref":EDIT})),
        )
            .into_response());
    }
    let id = field(&v, "id")?;
    if id.is_empty() || id.len() > 256 {
        return Err(BAD);
    }
    let key = format!(
        "state:upload:{}:{}",
        sha(s.actor.as_bytes()),
        sha(id.as_bytes())
    );
    if op == "/edge/begin" {
        let parts = v["parts"]
            .as_u64()
            .filter(|n| (1..=1024).contains(n))
            .ok_or(BAD)?;
        if !s
            .insert(&key, &json!({"path":path(&v)?,"parts":parts}))
            .await
            .map_err(super::unavailable)?
        {
            return Err(CONFLICT);
        }
        return Ok(Json(json!({})).into_response());
    }
    let upload = s.state(&key).await.map_err(super::unavailable)?;
    let parts = upload["parts"].as_u64().ok_or(CONFLICT)?;
    if op == "/edge/putPart" {
        let seq = v["seq"].as_u64().filter(|n| *n < parts).ok_or(BAD)?;
        let digest = field(&v, "sha256")?;
        let data = s.blob(digest).await.map_err(super::malformed)?;
        if data.is_empty()
            || v["size"] != data.len()
            || v["hash"] != Hash::hash_buffer(&data).to_string()
        {
            return Err(BAD);
        }
        if !s
            .insert(&format!("{key}:{seq}"), &json!(digest))
            .await
            .map_err(super::unavailable)?
        {
            return Err(CONFLICT);
        }
        return Ok(Json(json!({})).into_response());
    }
    if op != "/edge/finish" {
        return Err(StatusCode::NOT_FOUND);
    }
    let expected: Hash = field(&v, "expected")?.parse().map_err(super::malformed)?;
    let done = format!("{key}:done");
    let result = s.state(&done).await.map_err(super::unavailable)?;
    let rev = if result.is_null() {
        let mut bytes = Vec::new();
        for i in 0..parts {
            let part = s
                .state(&format!("{key}:{i}"))
                .await
                .map_err(super::unavailable)?;
            let data = s
                .blob(part.as_str().ok_or(CONFLICT)?)
                .await
                .map_err(super::unavailable)?;
            if bytes.len() + data.len() > 8 * LIMIT {
                return Err(LARGE);
            }
            bytes.extend_from_slice(&data);
        }
        let rev = commit(s.clone(), path(&upload)?, expected, bytes.into(), false).await?;
        if !s
            .insert(&done, &json!({"expected":expected,"rev":rev}))
            .await
            .map_err(super::unavailable)?
        {
            return Err(CONFLICT);
        }
        rev
    } else {
        if result["expected"] != expected.to_string() {
            return Err(CONFLICT);
        }
        field(&result, "rev")?.parse().map_err(super::unavailable)?
    };
    index(s, rev, None).await?;
    Ok(Json(json!({"rev":rev})).into_response())
}
