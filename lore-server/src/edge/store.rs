// Copyright 2026 Lore contributors
// SPDX-License-Identifier: MIT
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use bytes::Bytes;
use http::HeaderValue;
use http::StatusCode;
use lore_base::error::AddressNotFound;
use lore_base::types::Address;
use lore_base::types::Context;
use lore_base::types::Fragment;
use lore_base::types::FragmentFlags;
use lore_base::types::Hash;
use lore_base::types::Partition;
use lore_storage::FlushOptions;
use lore_storage::ImmutableStore;
use lore_storage::KeyType;
use lore_storage::KeyValueStream;
use lore_storage::MutableStore;
use lore_storage::ReadConsistency;
use lore_storage::StoreError;
use lore_storage::StoreGetData;
use lore_storage::StoreMatch;
use lore_storage::StoreMatchResult;
use lore_storage::StoreObliterateStats;
use lore_storage::immutable_store::CopyBehavior;
use lore_storage::local::store_lock::StoreGuard;
use reqwest::Client;
use reqwest::Method;
use serde_json::Value;
use serde_json::json;

pub(super) const LIMIT: usize = 8 << 20;
pub(super) fn valid_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
pub(super) fn sha(bytes: &[u8]) -> String {
    hex::encode(ring::digest::digest(&ring::digest::SHA256, bytes))
}

pub(super) struct Store {
    // Only RepositoryCreate can share its in-progress default branch with a retry.
    pub uncertain_claim: Option<AtomicBool>,
    pub partition: Partition,
    pub actor: String,
    pub client: Client,
    pub url: String,
    pub call: Option<HeaderValue>,
}

fn failure() -> StoreError {
    StoreError::internal("Edge store operation failed")
}
fn missing(address: Address) -> StoreError {
    StoreError::from(AddressNotFound::from(address))
}

type Map = BTreeMap<Hash, Hash>;

impl Store {
    fn check(&self, p: Partition) -> Result<(), StoreError> {
        if p != self.partition {
            return Err(failure());
        }
        Ok(())
    }
    async fn request(
        &self,
        path: &str,
        body: Option<Bytes>,
        limit: usize,
    ) -> Result<(StatusCode, Bytes), StoreError> {
        let method = if body.is_some() {
            Method::POST
        } else {
            Method::GET
        };
        let mut req = self
            .client
            .request(method, format!("{}/{}", self.url, path))
            .header("x-lore-call", self.call.clone().ok_or_else(failure)?);
        if let Some(data) = body {
            req = req
                .header(
                    "content-type",
                    if path == "blobs" {
                        "application/octet-stream"
                    } else {
                        "application/json"
                    },
                )
                .body(data);
        }
        let mut res = req.send().await.map_err(|_source| failure())?;
        let status = res.status();
        let mut bytes = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(|_source| failure())? {
            if chunk.len() > limit - bytes.len() {
                return Err(failure());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok((status, bytes.into()))
    }
    pub async fn blob(&self, digest: &str) -> Result<Bytes, StoreError> {
        if !valid_digest(digest) {
            return Err(failure());
        }
        let (status, data) = self
            .request(&format!("blobs/{digest}"), None, LIMIT)
            .await?;
        if status != StatusCode::OK || sha(&data) != digest {
            return Err(failure());
        }
        Ok(data)
    }
    pub async fn upload(&self, data: Bytes) -> Result<String, StoreError> {
        if data.is_empty() || data.len() > LIMIT {
            return Err(failure());
        }
        let digest = sha(&data);
        let (status, body) = self.request("blobs", Some(data), 1024).await?;
        let reply: Value = serde_json::from_slice(&body).map_err(|_source| failure())?;
        if status != StatusCode::OK || reply["sha256"] != digest {
            return Err(failure());
        }
        Ok(digest)
    }
    pub async fn state(&self, key: &str) -> Result<Value, StoreError> {
        let (status, body) = self.request(&format!("state/{key}"), None, 100_000).await?;
        if status != StatusCode::OK {
            return Err(failure());
        }
        serde_json::from_slice(&body).map_err(|_source| failure())
    }
    pub async fn cas(
        &self,
        key: &str,
        expected: &Value,
        value: &Value,
    ) -> Result<bool, StoreError> {
        let body = json!({"expected":expected,"value":value}).to_string();
        if body.len() > 100_000 {
            return Err(failure());
        }
        match self
            .request(&format!("state/{key}"), Some(body.into()), 1024)
            .await?
            .0
        {
            StatusCode::NO_CONTENT => Ok(true),
            StatusCode::CONFLICT => Ok(false),
            _ => Err(failure()),
        }
    }
    pub async fn insert(&self, key: &str, value: &Value) -> Result<bool, StoreError> {
        Ok(self.cas(key, &Value::Null, value).await? || self.state(key).await? == *value)
    }
    // One pointer per key type makes enumeration and updates observe the same snapshot.
    async fn snapshot(&self, t: KeyType) -> Result<(Value, Map), StoreError> {
        let old = self.state(&format!("state:keys:{}", t as u8)).await?;
        let map = if old.is_null() {
            Map::new()
        } else {
            let bytes = self.blob(old.as_str().ok_or_else(failure)?).await?;
            serde_json::from_slice(&bytes).map_err(|_source| failure())?
        };
        Ok((old, map))
    }
    async fn change(
        &self,
        p: Partition,
        k: Hash,
        t: KeyType,
        expected: Option<Hash>,
        value: Hash,
    ) -> Result<Hash, StoreError> {
        self.check(p)?;
        let key = self.stored_typed_key(k, t);
        // Unrelated keys of the same type compete for the snapshot pointer too.
        for attempt in 0..32 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1 << attempt.min(5))).await;
            }
            let (old, mut map) = self.snapshot(t).await?;
            let current = map.get(&key).copied().unwrap_or_default();
            if expected.is_some_and(|e| e != current) || value == current {
                return Ok(current);
            }
            if value.is_zero() {
                map.remove(&key);
            } else {
                map.insert(key, value);
            }
            let next = if map.is_empty() {
                Value::Null
            } else {
                Value::String(
                    self.upload(
                        serde_json::to_vec(&map)
                            .map_err(|_source| failure())?
                            .into(),
                    )
                    .await?,
                )
            };
            if self
                .cas(&format!("state:keys:{}", t as u8), &old, &next)
                .await?
            {
                return Ok(current);
            }
        }
        Err(failure())
    }
    async fn lookup(
        &self,
        p: Partition,
        a: Address,
    ) -> Result<Option<(Fragment, String)>, StoreError> {
        self.check(p)?;
        let value = self.state(&fragment_key(a)).await?;
        serde_json::from_value(value).map_err(|_source| failure())
    }
}

fn fragment_key(a: Address) -> String {
    format!("state:fragment:{}:{}", a.context, a.hash)
}

#[async_trait]
impl MutableStore for Store {
    async fn hold_for_command(self: Arc<Self>) -> Result<Option<StoreGuard>, StoreError> {
        Ok(None)
    }
    fn stored_typed_key(&self, mut key: Hash, t: KeyType) -> Hash {
        key.data_mut()[0] = t as u8;
        key
    }
    async fn load(self: Arc<Self>, p: Partition, k: Hash, t: KeyType) -> Result<Hash, StoreError> {
        self.check(p)?;
        self.snapshot(t)
            .await?
            .1
            .get(&self.stored_typed_key(k, t))
            .copied()
            .ok_or_else(|| missing(Address::zero_context_hash(k)))
    }
    async fn store(
        self: Arc<Self>,
        p: Partition,
        k: Hash,
        v: Hash,
        t: KeyType,
    ) -> Result<(), StoreError> {
        self.change(p, k, t, None, v).await.map(|_| ())
    }
    async fn compare_and_swap(
        self: Arc<Self>,
        p: Partition,
        k: Hash,
        e: Hash,
        v: Hash,
        t: KeyType,
    ) -> Result<Hash, StoreError> {
        // A retry may already have published this branch. Only a definite
        // conflict allows create_record to undo its metadata after a failed claim.
        if t == KeyType::BranchMetadata
            && v.is_zero()
            && self
                .uncertain_claim
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            return Err(failure());
        }
        let result = self.change(p, k, t, Some(e), v).await;
        if t == KeyType::BranchId
            && result.is_err()
            && let Some(flag) = &self.uncertain_claim
        {
            flag.store(true, Ordering::Relaxed);
        }
        result
    }
    async fn list(
        self: Arc<Self>,
        p: Partition,
        t: KeyType,
        _: ReadConsistency,
    ) -> Result<KeyValueStream, StoreError> {
        self.check(p)?;
        if t == KeyType::Untyped {
            return Ok(KeyValueStream::new().0);
        }
        let map = self.snapshot(t).await?.1;
        Ok(KeyValueStream::spawn(move |sender| async move {
            for entry in map {
                if sender.send(entry).is_err() {
                    break;
                }
            }
            Ok(())
        }))
    }
    async fn flush(self: Arc<Self>, _: FlushOptions) -> Result<(), StoreError> {
        Ok(())
    }
}

#[async_trait]
impl ImmutableStore for Store {
    fn isolates_partitions(&self) -> bool {
        true
    }
    async fn hold_for_command(self: Arc<Self>) -> Result<Option<StoreGuard>, StoreError> {
        Ok(None)
    }
    async fn get(self: Arc<Self>, p: Partition, a: Address) -> Result<StoreGetData, StoreError> {
        let (fragment, digest) = self.lookup(p, a).await?.ok_or_else(|| missing(a))?;
        lore_storage::immutable_store::validate_fragment_size(&fragment)?;
        let payload = if digest.is_empty() {
            Bytes::new()
        } else {
            self.blob(&digest).await?
        };
        lore_storage::immutable_store::validate_fragment_payload(&fragment, payload.len())?;
        Ok(StoreGetData {
            payload: Some(payload),
            ..StoreGetData::metadata(fragment, StoreMatch::MatchFull, p)
        })
    }
    async fn get_metadata(
        self: Arc<Self>,
        p: Partition,
        a: Address,
    ) -> Result<StoreGetData, StoreError> {
        let (mut fragment, _) = self.lookup(p, a).await?.ok_or_else(|| missing(a))?;
        lore_storage::immutable_store::validate_fragment_size(&fragment)?;
        // Placement is reported only when describing a held fragment.
        fragment.flags |= FragmentFlags::PayloadStoredDurable.bits();
        Ok(StoreGetData::metadata(fragment, StoreMatch::MatchFull, p))
    }
    async fn query(
        self: Arc<Self>,
        p: Partition,
        addresses: &[Address],
        results: &mut [StoreMatchResult],
    ) -> Result<(), StoreError> {
        self.check(p)?;
        if addresses.len() != results.len() {
            return Err(failure());
        }
        for (&a, out) in addresses.iter().zip(results) {
            *out = if self.lookup(p, a).await?.is_some() {
                StoreMatchResult {
                    match_made: StoreMatch::MatchFull,
                    partition: p,
                    context: a.context,
                    stored_local: false,
                    stored_durable: true,
                }
            } else {
                StoreMatchResult::default()
            };
        }
        Ok(())
    }
    async fn put(
        self: Arc<Self>,
        p: Partition,
        a: Address,
        mut f: Fragment,
        payload: Option<Bytes>,
        _: bool,
    ) -> Result<(), StoreError> {
        self.check(p)?;
        let data = payload.ok_or_else(failure)?;
        // A second write can report the placement learned from the first write.
        // Placement belongs to this store, not to the immutable representation.
        f.flags &= !FragmentFlags::PayloadStored.bits();
        lore_storage::immutable_store::validate_fragment_payload(&f, data.len())?;
        let digest = if data.is_empty() {
            String::new()
        } else {
            self.upload(data).await?
        };
        if !self.insert(&fragment_key(a), &json!([f, digest])).await? {
            return Err(failure());
        }
        Ok(())
    }
    async fn copy(
        self: Arc<Self>,
        _: Partition,
        _: Address,
        _: Partition,
        _: Context,
        _: CopyBehavior,
    ) -> Result<(), StoreError> {
        Err(failure())
    }
    async fn obliterate(
        self: Arc<Self>,
        _: Partition,
        _: Address,
        _: Arc<StoreObliterateStats>,
    ) -> Result<(), StoreError> {
        Err(failure())
    }
    async fn evict(
        self: Arc<Self>,
        _: usize,
        _: bool,
        _: Option<lore_storage::gc_event::GcEventSinkRef>,
    ) -> Result<usize, StoreError> {
        Ok(0)
    }
    async fn compact(
        self: Arc<Self>,
        _: usize,
        _: Option<usize>,
        _: bool,
        _: Option<lore_storage::gc_event::GcEventSinkRef>,
    ) -> Result<Option<usize>, StoreError> {
        Ok(None)
    }
    async fn compact_resume_at(self: Arc<Self>) -> Option<usize> {
        None
    }
    async fn verify(self: Arc<Self>, _: bool) -> Result<(), StoreError> {
        Ok(())
    }
    async fn flush(self: Arc<Self>, _: FlushOptions) -> Result<(), StoreError> {
        Ok(())
    }
    fn max_query_batch(&self) -> Option<usize> {
        Some(64)
    }
}
