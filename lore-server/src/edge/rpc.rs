// Copyright 2026 Lore contributors
// SPDX-License-Identifier: MIT
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::body::to_bytes;
use axum::extract::Request;
use axum::response::IntoResponse;
use axum::response::Response;
use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use lore_base::types::Partition;
use lore_proto::lore::environment::v1::environment_service_server::EnvironmentServiceServer;
use lore_proto::lore::model::v1::Repository;
use lore_proto::lore::repository::v1 as repo;
use lore_proto::lore::revision::v1 as rev;
use lore_proto::lore::storage::v1::storage_service_server::StorageServiceServer;
use lore_proto::lore::user::v1 as user;
use prost::Message;
use tonic::service::Routes;
use tower::Layer;
use tower::ServiceExt;

use super::BAD;
use super::DENIED;
use super::FAILED;
use super::Result;
use super::Store;
use crate::authnz::repository_authorizer::Action;
use crate::authnz::repository_authorizer::RepositoryAuthorizer;
use crate::authnz::repository_authorizer::VerifiedToken;
use crate::grpc::environment::v1::service::LoreEnvironmentV1Service;
use crate::grpc::handlers::repository_create::partition_metadata;
use crate::grpc::repository::v1::record::build_repository;
use crate::grpc::repository::v1::repository_create::create_configured;
use crate::grpc::revision::v1::branch_list::BranchListReads;
use crate::grpc::revision::v1::service::LoreRevisionV1Service;
use crate::grpc::revision::v1::service::RevisionServiceInstrumentProvider;
use crate::grpc::server::RevisionListAcceleration;
use crate::grpc::storage_service::LoreStorageService;
use crate::hooks::HookDispatcher;
use crate::notification::local::NotificationSender;

struct Delegation(Partition);

#[async_trait::async_trait]
impl RepositoryAuthorizer for Delegation {
    async fn check_repository_access(
        &self,
        _: Option<&VerifiedToken<'_>>,
        id: Partition,
        action: Action,
    ) -> std::result::Result<(), tonic::Status> {
        if id == self.0 && matches!(action, Action::Read | Action::Write) {
            Ok(())
        } else {
            Err(tonic::Status::permission_denied("Outside delegated access"))
        }
    }

    fn check_repository_access_sync(
        &self,
        _: Option<&VerifiedToken<'_>>,
        id: Partition,
        action: Action,
    ) -> Option<std::result::Result<(), tonic::Status>> {
        Some(if id == self.0 && matches!(action, Action::Read) {
            Ok(())
        } else {
            Err(tonic::Status::permission_denied("Outside delegated access"))
        })
    }
}

fn frame(message: impl Message) -> BytesMut {
    let mut data = BytesMut::with_capacity(message.encoded_len() + 5);
    data.put_u8(0);
    data.put_u32(message.encoded_len() as u32);
    message.encode_raw(&mut data);
    data
}

fn reply(message: impl Message) -> Response {
    finish(frame(message))
}

fn finish(mut body: BytesMut) -> Response {
    let status = b"grpc-status: 0\r\n";
    body.put_u8(128);
    body.put_u32(status.len() as u32);
    body.extend_from_slice(status);
    (
        [("content-type", "application/grpc-web+proto")],
        body.freeze(),
    )
        .into_response()
}

async fn receive(req: &mut Request, limit: usize) -> Result<Bytes> {
    tokio::time::timeout(
        Duration::from_secs(60),
        to_bytes(std::mem::take(req.body_mut()), limit),
    )
    .await
    .map_err(|_elapsed| http::StatusCode::REQUEST_TIMEOUT)?
    .map_err(super::malformed)
}

async fn unary(req: &mut Request) -> Result<Bytes> {
    let bytes = receive(req, 65536).await?;
    if bytes.len() < 5
        || bytes[0] != 0
        || u32::from_be_bytes(bytes[1..5].try_into().map_err(super::malformed)?) as usize
            != bytes.len() - 5
    {
        return Err(BAD);
    }
    Ok(bytes.slice(5..))
}

pub(super) fn revisions(s: Arc<Store>) -> anyhow::Result<LoreRevisionV1Service> {
    let auth = Arc::new(Delegation(s.partition));
    let reads = BranchListReads::new(Duration::ZERO, &RevisionServiceInstrumentProvider)?;
    Ok(LoreRevisionV1Service::new(
        s.clone(),
        None,
        s,
        Arc::new(NotificationSender::default()),
        Arc::new(HookDispatcher::empty()),
        auth,
        100,
        RevisionListAcceleration {
            step_keys: false,
            list_cache: false,
        },
        None,
        Duration::from_secs(60),
        NonZeroUsize::MIN,
        reads,
        NonZeroUsize::MIN,
    ))
}

pub(super) async fn dispatch(
    s: Arc<Store>,
    name: &str,
    revisions: &LoreRevisionV1Service,
    mut req: Request,
) -> Result<Response> {
    let path = req.uri().path().to_owned();
    let (service, method) = path.rsplit_once('/').ok_or(DENIED)?;
    let id = Bytes::copy_from_slice(s.partition.data());
    let auth = Arc::new(Delegation(s.partition));
    let routes = match (service, method) {
        (
            "/lore.storage.v1.StorageService",
            "Get"
            | "GetMetadata"
            | "GetResolved"
            | "Query"
            | "Verify"
            | "MutableLoad"
            | "Put"
            | "PutResolved"
            | "MutableStore"
            | "MutableCompareAndSwap",
        ) => Routes::new(
            StorageServiceServer::new(LoreStorageService::new(s.clone(), s.clone(), s, auth))
                .max_decoding_message_size(9 << 20),
        ),
        (
            "/lore.revision.v1.RevisionService",
            "BranchGet" | "BranchList" | "BranchMetadataGet" | "RevisionList" | "BranchPush"
            | "BranchCreate" | "BranchDelete" | "BranchMetadataSet",
        ) => {
            if method == "BranchCreate" {
                let mut input = rev::BranchCreateRequest::decode(unary(&mut req).await?)
                    .map_err(super::malformed)?;
                input.creator = Some(s.actor.clone());
                *req.body_mut() = Body::from(frame(input).freeze());
                req.headers_mut().remove("content-length");
            }
            let svc = revisions.with_stores(s.clone(), s);
            Routes::new(rev::revision_service_server::RevisionServiceServer::new(
                svc,
            ))
        }
        ("/lore.environment.v1.EnvironmentService", "EnvironmentGet") => Routes::new(
            EnvironmentServiceServer::new(LoreEnvironmentV1Service::new(Default::default())),
        ),
        ("/lore.repository.v1.RepositoryService", "RepositoryCreate") => {
            let mut input = repo::RepositoryCreateRequest::decode(unary(&mut req).await?)
                .map_err(super::malformed)?;
            if input.id != id || input.name != name {
                return Err(DENIED);
            }
            input.creator = Some(s.actor.clone());
            let response = create_configured(super::files::repo(&s), input)
                .await
                .map_err(|status| match status.code() {
                    tonic::Code::InvalidArgument => BAD,
                    tonic::Code::AlreadyExists => http::StatusCode::CONFLICT,
                    _ => FAILED,
                })?;
            return Ok(reply(response));
        }
        ("/lore.repository.v1.RepositoryService", "RepositoryGet") => {
            use repo::repository_get_request::Query;
            match repo::RepositoryGetRequest::decode(unary(&mut req).await?)
                .map_err(super::malformed)?
                .query
            {
                Some(Query::Id(v)) if v == id => (),
                Some(Query::Name(v)) if v == name => (),
                _ => return Err(DENIED),
            }
            return Ok(reply(repo::RepositoryGetResponse {
                repository: Some(record(&s, name).await?),
            }));
        }
        ("/lore.repository.v1.RepositoryService", "RepositoryList") => {
            let filter = repo::RepositoryListRequest::decode(unary(&mut req).await?)
                .map_err(super::malformed)?
                .creator;
            let repository = record(&s, name).await?;
            if filter.is_some_and(|creator| creator != repository.creator) {
                return Ok(finish(BytesMut::new()));
            }
            return Ok(reply(repo::RepositoryListResponse {
                repository: Some(repository),
            }));
        }
        ("/lore.repository.v1.RepositoryService", "RepositoryMetadataGet") => {
            if repo::RepositoryMetadataGetRequest::decode(unary(&mut req).await?)
                .map_err(super::malformed)?
                .id
                != id
            {
                return Err(DENIED);
            }
            return Ok(reply(repo::RepositoryMetadataGetResponse {
                metadata: repository_metadata(super::files::repo(&s)).await?,
            }));
        }
        ("/lore.user.v1.RepositoryRegistryService", "RepositoryList") => {
            user::RepositoryListRequest::decode(unary(&mut req).await?)
                .map_err(super::malformed)?;
            return Ok(reply(user::RepositoryListResponse {
                id,
                permission: vec!["read".into()],
            }));
        }
        ("/lore.user.v1.UserService", "UserGet" | "UserFind") => {
            let body = unary(&mut req).await?;
            let (partition, matched) = if method == "UserGet" {
                let req = user::UserGetRequest::decode(body).map_err(super::malformed)?;
                (req.partition, req.id.contains(&s.actor))
            } else {
                use user::user_find_request::Query;
                let req = user::UserFindRequest::decode(body).map_err(super::malformed)?;
                let matched = match req.query {
                    Some(Query::Username(name) | Query::DisplayName(name)) => name == s.actor,
                    None => false,
                };
                (req.partition, matched)
            };
            if !partition.is_empty() && partition != id {
                return Err(DENIED);
            }
            let user = matched
                .then(|| user::User {
                    id: s.actor.clone(),
                    username: s.actor.clone(),
                    display_name: s.actor.clone(),
                    ..Default::default()
                })
                .into_iter()
                .collect();
            return Ok(if method == "UserGet" {
                reply(user::UserGetResponse { user })
            } else {
                reply(user::UserFindResponse { user })
            });
        }
        _ => return Err(DENIED),
    };
    // Tonic decodes a unary body before starting the handler deadline. Preserve
    // streaming input and the BranchCreate frame already read and rewritten above.
    if !matches!(
        method,
        "Get" | "GetMetadata" | "GetResolved" | "Put" | "PutResolved" | "BranchCreate"
    ) {
        let body = receive(&mut req, (9 << 20) + 5).await?;
        *req.body_mut() = Body::from(body);
    }
    let web = tonic_web::GrpcWebLayer::new().layer(routes);
    let response = web.oneshot(req).await.map_err(super::unavailable)?;
    Ok(response.map(Body::new))
}

async fn repository_metadata(
    repository: Arc<lore_revision::repository::RepositoryContext>,
) -> Result<Bytes> {
    match lore_revision::repository::metadata_hash(repository).await {
        Ok(hash) => Ok(hash.into()),
        Err(e) if e.is_address_not_found() => Ok(Bytes::from_static(&[0; 32])),
        Err(_) => Err(FAILED),
    }
}

async fn record(s: &Arc<Store>, name: &str) -> Result<Repository> {
    let repository = super::files::repo(s);
    if let Some((metadata, hash)) = partition_metadata(repository.clone(), name)
        .await
        .map_err(super::unavailable)?
    {
        return Ok(build_repository(repository.id, &metadata, hash));
    }
    let mut default_branch_id = Bytes::new();
    let mut default_branch_name = String::new();
    for candidate in ["main", super::files::EDIT] {
        match lore_revision::branch::load_name_to_id_local(repository.clone(), candidate).await {
            Ok(branch) => {
                let metadata =
                    match lore_revision::branch::metadata_local(repository.clone(), branch).await {
                        Ok(metadata) => metadata,
                        Err(e) if e.is_branch_not_found() => continue,
                        Err(_) => return Err(FAILED),
                    };
                if lore_revision::branch::leaves_name(&metadata, candidate) {
                    continue;
                }
                default_branch_id = branch.into();
                default_branch_name = lore_revision::branch::name(&metadata)
                    .map_err(super::unavailable)?
                    .into();
                break;
            }
            Err(e) if e.is_branch_not_found() => (),
            Err(_) => return Err(FAILED),
        }
    }
    Ok(Repository {
        id: Bytes::copy_from_slice(s.partition.data()),
        name: name.into(),
        default_branch_id,
        default_branch_name,
        metadata: Bytes::from_static(&[0; 32]),
        ..Default::default()
    })
}
