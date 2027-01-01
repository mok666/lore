// Copyright 2026 Lore contributors
// SPDX-License-Identifier: MIT
use std::collections::BTreeMap;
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
use lore_revision::node::NodeID;
use lore_revision::node::ROOT_NODE;
use lore_revision::repository::RepositoryContext;
use lore_revision::state::Content;
use lore_revision::state::State;
use lore_storage::ImmutableStore;
use lore_storage::WriteOptions;
use lore_storage::defragment::MAX_FRAGMENT_TREE_DEPTH;
use lore_storage::defragment::checked_list;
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

pub(super) const CONFLICT: StatusCode = StatusCode::CONFLICT;
const LARGE: StatusCode = StatusCode::PAYLOAD_TOO_LARGE;
pub(super) const EDIT: &str = "artifact/edit";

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

enum Target<'a> {
    Read(&'a str),
    Edit,
}

async fn head(r: &Arc<RepositoryContext>, target: Target<'_>) -> Result<Option<(Context, Hash)>> {
    let name = match target {
        Target::Read(name) => name,
        Target::Edit => EDIT,
    };
    let id = match branch::load_name_to_id_local(r.clone(), name).await {
        Ok(id) => id,
        Err(e) if e.is_branch_not_found() => return Ok(None),
        Err(_) => return Err(FAILED),
    };
    // Empty branches lack a latest pointer. Read their metadata only once.
    let latest = match branch::load_latest_local(r.clone(), id).await {
        Ok(revision) => revision,
        Err(e) if e.is_branch_not_found() => Hash::default(),
        Err(_) => return Err(FAILED),
    };
    let metadata = live_metadata(r, id, name).await?;
    // Creation records ancestry before installing the inherited latest.
    // A read-only lookup must leave that pointer untouched.
    if matches!(target, Target::Edit)
        && latest.is_zero()
        && let Some(point) = branch::stack(&metadata).first()
        && !point.revision.is_zero()
    {
        match branch::store_synced_latest(r, id, latest, point.revision).await {
            Ok(()) => return Ok(Some((id, point.revision))),
            Err(e) if e.is_branch_advanced() => return Err(CONFLICT),
            Err(_) => return Err(FAILED),
        }
    }
    Ok(Some((id, latest)))
}

// Archive stamps the metadata before releasing the name. A stale claim
// must not send a writer down the new-branch path.
pub(super) async fn live_metadata(
    r: &Arc<RepositoryContext>,
    id: Context,
    name: &str,
) -> Result<Metadata> {
    live_metadata_if_present(r, id, name).await?.ok_or(CONFLICT)
}

/// Only a missing pointer permits bootstrap to repair an old name claim.
pub(super) async fn live_metadata_if_present(
    r: &Arc<RepositoryContext>,
    id: Context,
    name: &str,
) -> Result<Option<Metadata>> {
    let hash = match branch::metadata_hash(r.clone(), id).await {
        Ok(hash) => hash,
        Err(e) if e.is_branch_not_found() => return Ok(None),
        Err(_) => return Err(FAILED),
    };
    let metadata = branch::load_metadata(r.clone(), hash)
        .await
        .map_err(super::unavailable)?;
    if branch::leaves_name(&metadata, name) || branch::name(&metadata).is_err() {
        return Err(CONFLICT);
    }
    Ok(Some(metadata))
}

async fn tree(r: &Arc<RepositoryContext>, rev: Hash) -> Result<Arc<State>> {
    if rev.is_zero() {
        return Ok(State::new());
    }
    State::deserialize(r.clone(), rev)
        .await
        .map_err(super::unavailable)
}

async fn save_checked(s: &Store, key: &str, previous: &mut Value, offset: u64) -> Result<()> {
    let next = json!(offset);
    if !s
        .cas(key, previous, &next)
        .await
        .map_err(super::unavailable)?
    {
        let current = s.state(key).await.map_err(super::unavailable)?;
        if current.as_u64().is_none_or(|stored| stored < offset) {
            return Err(CONFLICT);
        }
    }
    *previous = next;
    Ok(())
}

async fn walk_file(
    s: &Arc<Store>,
    rev: Hash,
    path: &str,
    address: Address,
    size: u64,
    validate: bool,
) -> Result<()> {
    let key = format!("file:{rev}:{}", sha(path.as_bytes()));
    if !validate && !s.state(&key).await.map_err(super::unavailable)?.is_null() {
        return Ok(());
    }
    let mut stack = Vec::new();
    if size == 0 {
        if !address.hash.is_zero() && address.hash != Hash::hash_buffer(&[]) {
            return Err(FAILED);
        }
    } else {
        if address.hash.is_zero() {
            return Err(FAILED);
        }
        stack.push((address, 0..size, 0usize));
    }
    let mut checkpoint = if validate || size == 0 {
        Value::Null
    } else {
        s.state(&format!("state:progress:{key}"))
            .await
            .map_err(super::unavailable)?
    };
    let mut progress = super::progress::Progress::load(&checkpoint, size)?;
    // An immutable revision fixes the file's address and every child window. Keep
    // validation separate from publication so a checked prefix never exposes a leaf.
    let checked_key = format!("state:checked:{key}");
    let mut checked = if validate && size > 0 {
        s.state(&checked_key).await.map_err(super::unavailable)?
    } else {
        Value::Null
    };
    let mut offset = if checked.is_null() {
        progress.offset
    } else {
        checked.as_u64().filter(|n| *n <= size).ok_or(FAILED)?
    };
    while let Some((a, window, depth)) = stack.pop() {
        lore_base::cancellation::check_cancelled().map_err(super::unavailable)?;
        if window.end <= offset {
            continue;
        }
        if depth > MAX_FRAGMENT_TREE_DEPTH || window.start > offset {
            return Err(FAILED);
        }
        // A hole has no stored payload. Materialize bounded zero leaves for ordinary readers.
        if a.hash.is_zero() {
            if validate {
                offset = window.end;
                save_checked(s, &checked_key, &mut checked, offset).await?;
                continue;
            }
            while offset < window.end {
                lore_base::cancellation::check_cancelled().map_err(super::unavailable)?;
                let n = (window.end - offset).min(lore_storage::FRAGMENT_SIZE_THRESHOLD as u64);
                let zeros = Bytes::from(vec![0; n as usize]);
                let digest = s.upload(zeros.clone()).await.map_err(super::unavailable)?;

                let leaf = json!({"offset":offset,"size":n,"sha256":digest,"hash":Hash::hash_buffer(&zeros),"meta":format!("0:{n}:{n}")});
                progress
                    .append(s, &key, &mut checkpoint, leaf, &zeros, size)
                    .await?;
                offset = progress.offset;
            }
            continue;
        }
        let data = s
            .clone()
            .get(s.partition, a)
            .await
            .map_err(super::unavailable)?;
        let f = data.fragment;
        let payload = data.payload.ok_or(FAILED)?;
        if f.size_content != window.end - window.start {
            return Err(FAILED);
        }
        if f.flags & FragmentFlags::PayloadFragmented != 0 {
            if payload.is_empty() || !payload.len().is_multiple_of(size_of::<FragmentReference>()) {
                return Err(FAILED);
            }
            let checked = checked_list(&f, payload).map_err(super::unavailable)?;
            if checked.first.offset_content != window.start {
                return Err(FAILED);
            }
            let mut end = window.end;
            for child in checked
                .list
                .as_type_slice::<FragmentReference>()
                .iter()
                .rev()
            {
                stack.push((
                    Address {
                        context: a.context,
                        hash: child.hash,
                    },
                    child.offset_content..end,
                    depth + 1,
                ));
                end = child.offset_content;
            }
            continue;
        }
        if window.start != offset || f.size_content == 0 {
            return Err(FAILED);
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
        if validate {
            offset = window.end;
            save_checked(s, &checked_key, &mut checked, offset).await?;
            continue;
        }
        let leaf = json!({"offset":offset,"size":f.size_content,"sha256":sha(&payload),"hash":a.hash,"meta":format!("{:x}:{}:{}",f.flags,f.size_payload,f.size_content)});
        progress
            .append(s, &key, &mut checkpoint, leaf, &plain, size)
            .await?;
        offset = progress.offset;
    }
    if offset != size {
        return Err(FAILED);
    }
    if validate {
        return Ok(());
    }
    let count = progress.count;
    let summary = json!({"hash":progress.digest()?.to_string(),"size":size,"count":count});
    if !s.insert(&key, &summary).await.map_err(super::unavailable)? {
        return Err(CONFLICT);
    }
    Ok(())
}

// The gateway expires delegation on disconnect. Leave partial indexes without a
// summary and resume them on retry instead of using a handle after its call ends.
pub(super) enum Walk<'a> {
    Validate,
    Publish,
    List(&'a str),
}

pub(super) async fn index(s: Arc<Store>, rev: Hash, mode: Walk<'_>) -> Result<Vec<Value>> {
    let r = repo(&s);
    let state = tree(&r, rev).await?;
    let mut pending = vec![ROOT_NODE];
    let mut page = BTreeMap::new();
    while let Some(parent) = pending.pop() {
        for id in state
            .node_children(r.clone(), parent)
            .await
            .map_err(super::unavailable)?
        {
            lore_base::cancellation::check_cancelled().map_err(super::unavailable)?;
            let node = state
                .node(r.clone(), id)
                .await
                .map_err(super::unavailable)?;
            if node.is_deleted() {
                continue;
            }
            if !super::publishable(&node) {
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
            match mode {
                Walk::Publish | Walk::Validate => {
                    walk_file(
                        &s,
                        rev,
                        &path,
                        node.address,
                        node.size,
                        matches!(mode, Walk::Validate),
                    )
                    .await?;
                }
                Walk::List(cursor) if path.as_str() > cursor => {
                    page.insert(path, node.size);
                    if page.len() > 100 {
                        page.pop_last();
                    }
                }
                Walk::List(_) => (),
            }
        }
    }
    let mut rows = Vec::with_capacity(page.len());
    for (path, size) in page {
        lore_base::cancellation::check_cancelled().map_err(super::unavailable)?;
        let file = s
            .state(&format!("file:{rev}:{}", sha(path.as_bytes())))
            .await
            .map_err(super::unavailable)?;
        let hash = file["hash"].as_str().ok_or(FAILED)?;
        rows.push(json!({"rev":rev,"path":path,"size":size,"hash":hash}));
    }
    Ok(rows)
}

struct Conditions {
    expected: Option<Hash>,
    expected_base: Option<Hash>,
}

impl Conditions {
    fn parse(body: &Value) -> Result<Self> {
        let optional = |key: &str| {
            body.get(key)
                .map(|value| {
                    value
                        .as_str()
                        .ok_or(BAD)?
                        .parse::<Hash>()
                        .map_err(super::malformed)
                })
                .transpose()
        };
        let expected = optional("expected")?;
        let expected_base = optional("expected_base")?;
        if expected.is_none() && expected_base.is_none() {
            return Err(BAD);
        }
        Ok(Self {
            expected,
            expected_base,
        })
    }

    fn operation(&self, key: &str, path: &str, base: Hash) -> String {
        // Preserve the digest of interrupted revision-only uploads.
        let input = match self.expected_base {
            Some(previous) => json!([key, self.expected, path, base, previous]),
            None => json!([key, self.expected, path, base]),
        };
        sha(input.to_string().as_bytes())
    }
}

// Name lookup folds case, but the file index uses the spelling in the tree.
async fn indexed_base(
    s: &Store,
    r: &Arc<RepositoryContext>,
    state: &State,
    rev: Hash,
    path: &str,
) -> Result<(NodeID, Hash)> {
    let node = match state.locate_node(r.clone(), path).await {
        Ok(found) if found.is_valid() => found.own_node().ok_or(CONFLICT)?,
        Ok(_) => return Err(CONFLICT),
        Err(e) if e.is_node_not_found() => return Err(CONFLICT),
        Err(_) => return Err(FAILED),
    };
    let stored = state
        .node_path(r.clone(), node)
        .await
        .map_err(super::unavailable)?;
    let summary = s
        .state(&format!("file:{rev}:{}", sha(stored.as_bytes())))
        .await
        .map_err(super::unavailable)?;
    if summary.is_null() {
        return Err(CONFLICT);
    }
    let base = summary["hash"]
        .as_str()
        .ok_or(FAILED)?
        .parse()
        .map_err(super::unavailable)?;
    Ok((node, base))
}

async fn commit(
    s: Arc<Store>,
    path: &str,
    key: &str,
    conditions: &Conditions,
    bytes: Bytes,
    operation: &str,
) -> Result<Hash> {
    let r = repo(&s);
    let edit = head(&r, Target::Edit).await?;
    let (source, parent) = match edit {
        Some(current) => current,
        None => head(&r, Target::Read("main"))
            .await?
            .unwrap_or((Context::from(s.partition), Hash::default())),
    };
    let state = tree(&r, parent).await?;
    // The tip and its operation record advance atomically. A retry can repair side records.
    if edit.is_some() && !parent.is_zero() {
        let metadata = Metadata::deserialize(r.clone(), state.metadata_hash())
            .await
            .map_err(super::unavailable)?;
        if metadata.get_string("edge-operation").ok() == Some(operation)
            && metadata.get_string(CREATED_BY).ok() == Some(s.actor.as_str())
        {
            return Ok(parent);
        }
    }
    if conditions
        .expected
        .is_some_and(|expected| parent != expected)
    {
        return Err(CONFLICT);
    }
    let checked = if let Some(previous) = conditions.expected_base {
        if parent.is_zero() {
            return Err(CONFLICT);
        }
        let (node, base) = indexed_base(&s, &r, &state, parent, path).await?;
        if base != previous {
            return Err(CONFLICT);
        }
        Some(node)
    } else {
        None
    };
    // A retry must not apply the same upload to a later revision, even if
    // the path has since returned to the same content.
    if !s
        .insert(&format!("{key}:intent"), &json!([operation, parent]))
        .await
        .map_err(super::unavailable)?
    {
        return Err(CONFLICT);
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
                branch: source,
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
        .map_err(|e| {
            if e.is_branch_already_exists() {
                CONFLICT
            } else {
                FAILED
            }
        })?;
        id
    };
    let mut dir = ROOT_NODE;
    let mut segments = path.split('/');
    let name = segments.next_back().ok_or(BAD)?;
    let name_hash = hash_string(name);
    let existing = if let Some(id) = checked {
        Some(id)
    } else {
        for name in segments {
            let name_hash = hash_string(name);
            let existing = state
                .find_live_subnode_if_present(r.clone(), dir, name_hash)
                .await
                .map_err(super::unavailable)?;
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
        }
        state
            .find_live_subnode_if_present(r.clone(), dir, name_hash)
            .await
            .map_err(super::unavailable)?
            .map(|(id, _)| id)
    };
    let size = bytes.len() as u64;
    let (context, mode) = if let Some(id) = existing {
        let node = state
            .node(r.clone(), id)
            .await
            .map_err(super::unavailable)?;
        if !node.is_file() {
            return Err(CONFLICT);
        }
        (node.address.context, node.mode)
    } else {
        (Context::from(uuid::Uuid::new_v4()), 0o644)
    };
    let address = if bytes.is_empty() {
        Address {
            context,
            hash: Hash::default(),
        }
    } else {
        immutable::write(r.clone(), context, bytes, WriteOptions::default())
            .await
            .map_err(super::unavailable)?
    };
    if let Some(id) = existing {
        state
            .node_modify_staged(
                &r,
                id,
                &Content {
                    address,
                    size,
                    mode,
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
                    mode,
                    size,
                    address,
                    ..Default::default()
                },
                name,
            )
            .await
            .map_err(super::unavailable)?;
    }
    let mut metadata = Metadata::new();
    metadata.set_branch(branch).map_err(super::unavailable)?;
    metadata
        .set_timestamp(lore_revision::util::time::timestamp())
        .map_err(super::unavailable)?;
    metadata
        .set_string(CREATED_BY, &s.actor)
        .map_err(super::unavailable)?;
    metadata
        .set_string("edge-operation", operation)
        .map_err(super::unavailable)?;
    commit_in_memory_revision(r, &token, state, metadata, parent, Hash::default(), branch)
        .await
        .map_err(|e| {
            if e.error.is_branch_advanced() {
                CONFLICT
            } else {
                FAILED
            }
        })
}

pub(super) async fn dispatch(
    s: Arc<Store>,
    req: Request,
    receivers: &tokio::sync::Semaphore,
    assemblies: &tokio::sync::Semaphore,
) -> Result<Response> {
    let op = req.uri().path().to_owned();
    if !matches!(
        op.as_str(),
        "/edge/list" | "/edge/begin" | "/edge/putPart" | "/edge/finish"
    ) {
        return Err(StatusCode::NOT_FOUND);
    }
    let reservation = receivers
        .try_acquire()
        .map_err(|_busy| StatusCode::TOO_MANY_REQUESTS)?;
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        to_bytes(req.into_body(), LIMIT),
    )
    .await
    .map_err(|_elapsed| StatusCode::REQUEST_TIMEOUT)?
    .map_err(|_source| LARGE)?;
    let permit = if op == "/edge/finish" {
        Some(
            assemblies
                .try_acquire()
                .map_err(|_busy| StatusCode::TOO_MANY_REQUESTS)?,
        )
    } else {
        None
    };

    let v: Value = serde_json::from_slice(&body).map_err(super::malformed)?;
    drop(body);
    if v.get("content").is_some() {
        return Err(BAD);
    }
    // Only finish transfers the parsed body to an assembly slot.
    if permit.is_some() {
        drop(reservation);
    }
    if op == "/edge/list" {
        let name = field(&v, "ref")?;
        let (_, rev) = head(&repo(&s), Target::Read(name))
            .await?
            .ok_or(StatusCode::NOT_FOUND)?;
        return Ok(Json(
            index(
                s,
                rev,
                Walk::List(match v.get("cursor") {
                    Some(value) => value.as_str().ok_or(BAD)?,
                    None => "",
                }),
            )
            .await?,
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
        let parts = v["parts"].as_u64().filter(|n| *n <= 1024).ok_or(BAD)?;
        if !s
            .insert(&key, &json!({"path":path(&v)?,"parts":parts}))
            .await
            .map_err(super::unavailable)?
        {
            return Err(CONFLICT);
        }
        return Ok(Json(json!({})).into_response());
    }
    let conditions = (op == "/edge/finish")
        .then(|| Conditions::parse(&v))
        .transpose()?;
    let upload = s.state(&key).await.map_err(super::unavailable)?;
    let parts = upload["parts"].as_u64().ok_or(CONFLICT)?;
    let Some(conditions) = conditions else {
        let seq = v["seq"].as_u64().filter(|n| *n < parts).ok_or(BAD)?;
        let digest = field(&v, "sha256")?;
        if !super::store::valid_digest(digest) {
            return Err(BAD);
        }
        let data = s.blob(digest).await.map_err(super::unavailable)?;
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
    };
    let path = path(&upload)?;
    let done = format!("{key}:done");
    let result = s.state(&done).await.map_err(super::unavailable)?;
    let (rev, base) = if result.is_null() {
        let mut bytes = Vec::new();
        for i in 0..parts {
            lore_base::cancellation::check_cancelled().map_err(super::unavailable)?;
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
        let base = Hash::hash_buffer(&bytes);
        let operation = conditions.operation(&key, path, base);
        let rev = commit(
            s.clone(),
            path,
            &key,
            &conditions,
            Bytes::from(bytes),
            &operation,
        )
        .await?;
        let completion = json!({
            "expected":conditions.expected,
            "expected_base":conditions.expected_base,
            "rev":rev,
            "base":base
        });
        if !s
            .insert(&done, &completion)
            .await
            .map_err(super::unavailable)?
        {
            return Err(CONFLICT);
        }
        (rev, Some(base))
    } else {
        if result["expected"] != json!(conditions.expected)
            || result["expected_base"] != json!(conditions.expected_base)
        {
            return Err(CONFLICT);
        }
        let rev = field(&result, "rev")?.parse().map_err(super::unavailable)?;
        let base = result
            .get("base")
            .map(|value| {
                value
                    .as_str()
                    .ok_or(FAILED)?
                    .parse::<Hash>()
                    .map_err(super::unavailable)
            })
            .transpose()?;
        (rev, base)
    };
    index(s.clone(), rev, Walk::Publish).await?;
    // Older completion records only stored the revision and its precondition.
    let base = if let Some(base) = base {
        base
    } else {
        let r = repo(&s);
        let state = tree(&r, rev).await?;
        indexed_base(&s, &r, &state, rev, path).await?.1
    };
    Ok((
        [("x-lore-revision", rev.to_string())],
        Json(json!({"rev":rev,"base":base,"ref":EDIT})),
    )
        .into_response())
}
