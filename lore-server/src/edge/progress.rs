// Copyright 2026 Lore contributors
// SPDX-License-Identifier: MIT
//! Resume the file digest without fetching any completed leaf again.
use blake3::hazmat::ChainingValue;
use blake3::hazmat::HasherExt;
use blake3::hazmat::Mode;
use blake3::hazmat::merge_subtrees_non_root;
use blake3::hazmat::merge_subtrees_root;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use super::FAILED;
use super::Result;
use super::Store;
use super::files::CONFLICT;
use super::unavailable;

/// Complete BLAKE3 subtrees covering the prefix, and at most one pending chunk.
/// The last chunk stays pending because only the root produces the file digest.
#[derive(Default, Serialize, Deserialize)]
pub(super) struct Progress {
    pub count: u64,
    pub offset: u64,
    subtrees: Vec<ChainingValue>,
    tail: Vec<u8>,
}

impl Progress {
    pub fn load(value: &Value, size: u64) -> Result<Self> {
        if value.is_null() {
            return Ok(Self::default());
        }
        let p: Self = serde_json::from_value(value.clone()).map_err(unavailable)?;
        let chunks = p.offset.saturating_sub(1) / blake3::CHUNK_LEN as u64;
        if p.offset > size
            || p.count > p.offset
            || p.tail.len() as u64 != p.offset - chunks * blake3::CHUNK_LEN as u64
            || p.subtrees.len() != chunks.count_ones() as usize
        {
            return Err(FAILED);
        }
        Ok(p)
    }

    fn update(&mut self, mut bytes: &[u8]) -> Result<()> {
        while !bytes.is_empty() {
            if self.tail.len() == blake3::CHUNK_LEN {
                let start = self.offset - blake3::CHUNK_LEN as u64;
                let mut right = blake3::Hasher::new()
                    .set_input_offset(start)
                    .update(&self.tail)
                    .finalize_non_root();
                // Each trailing zero closes another pair of equally sized subtrees.
                for _ in 0..(self.offset / blake3::CHUNK_LEN as u64).trailing_zeros() {
                    right = merge_subtrees_non_root(
                        &self.subtrees.pop().ok_or(FAILED)?,
                        &right,
                        Mode::Hash,
                    );
                }
                self.subtrees.push(right);
                self.tail.clear();
            }
            let n = bytes.len().min(blake3::CHUNK_LEN - self.tail.len());
            self.tail.extend_from_slice(&bytes[..n]);
            self.offset += n as u64;
            bytes = &bytes[n..];
        }
        Ok(())
    }

    pub fn digest(mut self) -> Result<blake3::Hash> {
        if self.subtrees.is_empty() {
            return Ok(blake3::hash(&self.tail));
        }
        let mut right = blake3::Hasher::new()
            .set_input_offset(self.offset - self.tail.len() as u64)
            .update(&self.tail)
            .finalize_non_root();
        while self.subtrees.len() > 1 {
            right =
                merge_subtrees_non_root(&self.subtrees.pop().ok_or(FAILED)?, &right, Mode::Hash);
        }
        Ok(merge_subtrees_root(
            self.subtrees.first().ok_or(FAILED)?,
            &right,
            Mode::Hash,
        ))
    }

    /// Only advance after the leaf is durable. A lost checkpoint response can leave
    /// the next row present, so check it before attempting a conditional write.
    pub async fn append(
        &mut self,
        s: &Store,
        key: &str,
        old: &mut Value,
        leaf: Value,
        plain: &[u8],
        size: u64,
    ) -> Result<()> {
        let row = format!("{key}:{}", self.count);
        let existing = s.state(&row).await.map_err(unavailable)?;
        if existing.is_null() {
            if !s.insert(&row, &leaf).await.map_err(unavailable)? {
                return Err(CONFLICT);
            }
        } else if existing != leaf {
            return Err(CONFLICT);
        }
        self.update(plain)?;
        self.count += 1;
        if self.offset < size {
            let next = serde_json::to_value(&*self).map_err(unavailable)?;
            let checkpoint = format!("state:progress:{key}");
            if !s.cas(&checkpoint, old, &next).await.map_err(unavailable)?
                && s.state(&checkpoint).await.map_err(unavailable)? != next
            {
                return Err(CONFLICT);
            }
            *old = next;
        }
        Ok(())
    }
}
