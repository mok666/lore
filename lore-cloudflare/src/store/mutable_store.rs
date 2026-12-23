// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
//! The mutable store, held in one Turso table (spec §4.3).
//!
//! One row per key, and the first byte of the key names its [`KeyType`]. A zero value is not a row:
//! storing one removes the row, a compare and swap that writes one removes the row, and every read
//! treats such a row as no value at all. That keeps `load`'s contract — a zero value is the same as
//! no value — and `store`'s in one rule.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use libsql::Value;
use lore_base::error::AddressNotFound;
use lore_base::types::Address;
use lore_base::types::Hash;
use lore_base::types::Partition;
use lore_storage::FlushOptions;
use lore_storage::KeyType;
use lore_storage::KeyValueStream;
use lore_storage::MutableStore;
use lore_storage::ReadConsistency;
use lore_storage::StoreError;
use lore_storage::local::store_lock::StoreGuard;
use tokio::sync::mpsc::UnboundedSender;
use tracing::Instrument;

use crate::store::blob_to_hash;
use crate::store::cell;
use crate::store::discard;
use crate::store::hash_blob;
use crate::store::key_type_blob;
use crate::store::partition_blob;
use crate::store::typed_key;
use crate::turso::TursoError;
use crate::turso::TursoErrorKind;
use crate::turso::TursoExecutor;
use crate::turso::TursoLimits;
use crate::turso::TursoRow;
use crate::turso::retry::retry_within_deadline;
use crate::turso::retry::within_deadline;

/// How many rows one page of `list` asks for.
///
/// `list` has no cursor in its signature, so the store pages behind it: a smaller page means more
/// round trips, a larger one more memory held at once.
pub const LIST_PAGE_SIZE: usize = 1000;

/// The value stored for a key, if it holds one. A row holding a zero value is not a row.
const LOAD_SQL: &str = "SELECT value FROM mutable \
     WHERE repository_id = ?1 AND key = ?2 AND value <> zeroblob(32)";

/// Write a value, replacing whatever was there.
const STORE_SQL: &str = "INSERT INTO mutable (repository_id, key, value) VALUES (?1, ?2, ?3) \
     ON CONFLICT (repository_id, key) DO UPDATE SET value = excluded.value";

/// Remove a key, whether or not it is there.
const DELETE_SQL: &str = "DELETE FROM mutable WHERE repository_id = ?1 AND key = ?2";

/// One page of a key type's keys, in the order the primary key holds them.
///
/// The cursor is the `(repository_id, key)` pair of the previous page's last row, and the
/// comparison is in that same order, so that with a null partition — every repository at once —
/// two repositories holding the same key cannot make a page boundary lose a row.
///
/// A null partition is 16 zero bytes, and a null cursor is a null parameter rather than a zero
/// pair, because a row's repository may legitimately be zero.
const LIST_SQL: &str = "SELECT repository_id, key, value FROM mutable \
     WHERE (?1 = zeroblob(16) OR repository_id = ?1) \
       AND value <> zeroblob(32) \
       AND substr(key, 1, 1) = ?2 \
       AND (?3 IS NULL OR (repository_id, key) > (?3, ?4)) \
     ORDER BY repository_id, key \
     LIMIT ?5";

/// A mutable key-value store in a Turso database.
pub struct CloudflareMutableStore {
    executor: Arc<dyn TursoExecutor>,
    limits: TursoLimits,
}

impl CloudflareMutableStore {
    pub fn new(executor: Arc<dyn TursoExecutor>, limits: TursoLimits) -> Self {
        Self { executor, limits }
    }

    /// The value stored for a key, or `None` when no value is stored.
    ///
    /// The contract's `AddressNotFound` is for the caller: `list` and a compare and swap both need
    /// the absence itself.
    async fn load_value(
        &self,
        partition: Partition,
        key: Hash,
        key_type: KeyType,
    ) -> Result<Option<Hash>, StoreError> {
        let key = typed_key(key, key_type);

        let rows = retry_within_deadline!(
            self.limits,
            self.executor
                .query(LOAD_SQL, vec![partition_blob(partition), hash_blob(&key)])
        )
        .map_err(|error| error.into_store_error("loading a mutable value"))?;

        match rows.first() {
            Some(row) => Ok(Some(blob_to_hash("value", cell(row, 0, LOAD_SQL)?)?)),
            None => Ok(None),
        }
    }

    /// Write a value, or remove the key when the value is zero.
    ///
    /// One statement, so no transaction is needed, and writing the same value again leaves the
    /// same table: a lost answer is safe to reissue.
    async fn store_value(
        &self,
        partition: Partition,
        key: Hash,
        value: Hash,
        key_type: KeyType,
    ) -> Result<(), StoreError> {
        let key = typed_key(key, key_type);

        let (sql, parameters) = if value.is_zero() {
            (DELETE_SQL, vec![partition_blob(partition), hash_blob(&key)])
        } else {
            (
                STORE_SQL,
                vec![
                    partition_blob(partition),
                    hash_blob(&key),
                    hash_blob(&value),
                ],
            )
        };

        // The macro may run the operation again, and a value that was moved into the first
        // attempt is not there for the second, so the parameters are handed over afresh.
        retry_within_deadline!(self.limits, self.executor.execute(sql, parameters.clone()))
            .map_err(|error| error.into_store_error("storing a mutable value"))?;

        Ok(())
    }

    /// Swap a value when the current one matches, inside the store's deadline.
    ///
    /// Reading the current value and writing in separate transactions would let a write between
    /// them make the decision stale, so the transaction takes the write lock at its first
    /// statement and holds it across both. That lock is also why the whole of it is bounded: the
    /// driver waits on a transaction for as long as the server does, and a swap that waited there
    /// would be waiting on another client rather than on the database (spec §4.1).
    ///
    /// A lost `COMMIT` is not retried and the answer is not read back: another client may have
    /// written since, so the outcome is not knowable. The caller gets `Disconnected` and decides.
    async fn compare_and_swap_value(
        &self,
        partition: Partition,
        key: Hash,
        expected: Hash,
        value: Hash,
        key_type: KeyType,
    ) -> Result<Hash, StoreError> {
        within_deadline(
            self.limits.timeout,
            |error| error.into_store_error("swapping a value"),
            self.compare_and_swap_transaction(partition, key, expected, value, key_type),
        )
        .await
    }

    /// Swap a value when the current one matches: one transaction, bounded by its caller.
    async fn compare_and_swap_transaction(
        &self,
        partition: Partition,
        key: Hash,
        expected: Hash,
        value: Hash,
        key_type: KeyType,
    ) -> Result<Hash, StoreError> {
        let key = typed_key(key, key_type);
        let partition_parameter = partition_blob(partition);
        let key_parameter = hash_blob(&key);

        // A swap from a value to that same value (including zero to zero on an absent key) writes
        // nothing and leaves the table untouched, so a strongly consistent read answers it without
        // taking a write lock or creating a row.
        if expected == value {
            let rows = self
                .executor
                .query(LOAD_SQL, vec![partition_parameter, key_parameter])
                .await
                .map_err(|error| error.into_store_error("reading the current value to swap"))?;

            let current = match rows.first() {
                Some(row) => blob_to_hash("value", cell(row, 0, LOAD_SQL)?)?,
                None => Hash::default(),
            };
            return Ok(current);
        }

        // Acquiring the write lock can collide with another concurrent writer (`SQLITE_BUSY` /
        // `SlowDown`). No statement has run yet, so backing off within the caller's deadline is
        // safe; `Disconnected` is never retried because whether the server applied a swap is
        // unknown.
        let mut backoff_ms = self.limits.retry.start_millis.max(1);
        let max_backoff_ms = self.limits.retry.max_millis.max(backoff_ms);
        let transaction = loop {
            match self.executor.begin_immediate().await {
                Ok(tx) => break tx,
                Err(error) if error.kind() == TursoErrorKind::SlowDown => {
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = backoff_ms.saturating_mul(2).min(max_backoff_ms);
                }
                Err(error) => {
                    return Err(error.into_store_error("opening a transaction to swap a value"));
                }
            }
        };

        let rows = transaction
            .query(
                LOAD_SQL,
                vec![partition_parameter.clone(), key_parameter.clone()],
            )
            .await
            .map_err(|error| error.into_store_error("reading the current value to swap"));

        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                discard(transaction, "could not read the current value").await;
                return Err(error);
            }
        };

        let current = match rows.first() {
            Some(row) => Some(blob_to_hash("value", cell(row, 0, LOAD_SQL)?)?),
            None => None,
        };

        // A row holding a zero value is not a row, so an absent key matches a zero expectation and
        // nothing else.
        let matches = match current {
            Some(current) => current == expected,
            None => expected.is_zero(),
        };

        if !matches {
            // Nothing was written, so the outcome is settled: what is there is what the caller
            // asked for, and the answer is the current value.
            discard(transaction, "the current value did not match").await;
            return Ok(current.unwrap_or_default());
        }

        let (sql, parameters) = if value.is_zero() {
            (
                DELETE_SQL,
                vec![partition_parameter.clone(), key_parameter.clone()],
            )
        } else {
            (
                STORE_SQL,
                vec![
                    partition_parameter.clone(),
                    key_parameter.clone(),
                    hash_blob(&value),
                ],
            )
        };

        if let Err(error) = transaction.execute(sql, parameters).await {
            discard(transaction, "could not write the new value").await;
            return Err(error.into_store_error("writing the new value of a swap"));
        }

        transaction
            .commit()
            .await
            .map_err(|error| error.into_store_error("committing a swap"))?;

        Ok(expected)
    }

    /// One page of keys and values, in primary key order.
    async fn list_page(
        &self,
        partition: Partition,
        key_type: KeyType,
        cursor: Option<(Partition, Hash)>,
    ) -> Result<Vec<TursoRow>, TursoError> {
        let (cursor_repository, cursor_key) = match cursor {
            Some((repository, key)) => (partition_blob(repository), hash_blob(&key)),
            None => (Value::Null, Value::Null),
        };

        self.executor
            .query(
                LIST_SQL,
                vec![
                    partition_blob(partition),
                    key_type_blob(key_type),
                    cursor_repository,
                    cursor_key,
                    Value::Integer(LIST_PAGE_SIZE as i64),
                ],
            )
            .await
    }

    /// Every page of a key type's keys, sent as they arrive.
    ///
    /// The caller may stop reading, in which case the send fails and there is nothing left to do.
    ///
    /// # Errors
    ///
    /// The error of a page that can't be read, once its retries run out where its answer is lost.
    /// The pairs sent before it are not the whole listing.
    async fn list_pages(
        &self,
        partition: Partition,
        key_type: KeyType,
        sender: &UnboundedSender<(Hash, Hash)>,
    ) -> Result<(), StoreError> {
        let mut cursor = None;

        loop {
            let rows =
                retry_within_deadline!(self.limits, self.list_page(partition, key_type, cursor))
                    .map_err(|error| error.into_store_error("listing a mutable store's keys"))?;

            let more = rows.len() == LIST_PAGE_SIZE;

            for row in &rows {
                let repository =
                    crate::store::blob_to_partition("repository_id", cell(row, 0, LIST_SQL)?)?;
                let key = blob_to_hash("key", cell(row, 1, LIST_SQL)?)?;
                let value = blob_to_hash("value", cell(row, 2, LIST_SQL)?)?;

                if sender.send((key, value)).is_err() {
                    return Ok(());
                }

                cursor = Some((repository, key));
            }

            if !more {
                return Ok(());
            }
        }
    }
}

#[async_trait]
impl MutableStore for CloudflareMutableStore {
    async fn hold_for_command(self: Arc<Self>) -> Result<Option<StoreGuard>, StoreError> {
        // Remote store: no on-disk files to claim.
        Ok(None)
    }

    fn stored_typed_key(&self, key: Hash, key_type: KeyType) -> Hash {
        typed_key(key, key_type)
    }

    #[tracing::instrument(name = "CloudflareMutableStore::load", skip_all)]
    async fn load(
        self: Arc<Self>,
        partition: Partition,
        key: Hash,
        key_type: KeyType,
    ) -> Result<Hash, StoreError> {
        match self.load_value(partition, key, key_type).await? {
            Some(value) => Ok(value),
            None => Err(StoreError::from(AddressNotFound::from(
                Address::zero_context_hash(key),
            ))),
        }
    }

    #[tracing::instrument(name = "CloudflareMutableStore::store", skip_all)]
    async fn store(
        self: Arc<Self>,
        partition: Partition,
        key: Hash,
        value: Hash,
        key_type: KeyType,
    ) -> Result<(), StoreError> {
        self.store_value(partition, key, value, key_type).await
    }

    #[tracing::instrument(name = "CloudflareMutableStore::compare_and_swap", skip_all)]
    async fn compare_and_swap(
        self: Arc<Self>,
        partition: Partition,
        key: Hash,
        expected: Hash,
        value: Hash,
        key_type: KeyType,
    ) -> Result<Hash, StoreError> {
        self.compare_and_swap_value(partition, key, expected, value, key_type)
            .await
    }

    #[tracing::instrument(name = "CloudflareMutableStore::list", skip_all)]
    async fn list(
        self: Arc<Self>,
        partition: Partition,
        key_type: KeyType,
        // Turso reads the primary strongly, which satisfies both `Strong` and `Eventual`.
        _consistency: ReadConsistency,
    ) -> Result<KeyValueStream, StoreError> {
        // Every key carries its type in its first byte, and `Untyped` is the type of a key that has
        // none, so asking for it names no rows. The local store answers the same way, and the
        // conformance harness checks it.
        if key_type == KeyType::Untyped {
            return Ok(KeyValueStream::new().0);
        }

        Ok(KeyValueStream::spawn(|sender| {
            async move { self.list_pages(partition, key_type, &sender).await }.in_current_span()
        }))
    }

    #[tracing::instrument(name = "CloudflareMutableStore::flush", skip_all)]
    async fn flush(self: Arc<Self>, _options: FlushOptions) -> Result<(), StoreError> {
        // Every statement is committed by the server before its answer comes back, so there is
        // nothing waiting here. The AWS store is a no-op for the same reason.
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use futures::StreamExt;

    use super::*;
    use crate::turso::TursoTransaction;
    use crate::turso::TursoValues;

    type MutableRows = BTreeMap<(Vec<u8>, Vec<u8>), Vec<u8>>;

    #[derive(Default)]
    struct InMemoryTurso {
        rows: Mutex<MutableRows>,
        begin_calls: AtomicUsize,
        write_calls: AtomicUsize,
        busy_begins_remaining: AtomicUsize,
        fail_next_begin_disconnected: Mutex<bool>,
    }

    impl InMemoryTurso {
        fn blob(value: &Value) -> Vec<u8> {
            match value {
                Value::Blob(bytes) => bytes.clone(),
                other => panic!("expected blob parameter, got {other:?}"),
            }
        }

        fn query_sync(&self, sql: &str, params: &[Value]) -> Vec<TursoRow> {
            let rows = self.rows.lock().unwrap();
            if sql == LOAD_SQL {
                let key = (Self::blob(&params[0]), Self::blob(&params[1]));
                match rows.get(&key) {
                    Some(v) if v.iter().any(|&b| b != 0) => vec![vec![Value::Blob(v.clone())]],
                    _ => Vec::new(),
                }
            } else if sql == LIST_SQL {
                let partition = Self::blob(&params[0]);
                let all_partitions = partition.iter().all(|&b| b == 0);
                let key_type = Self::blob(&params[1]);
                rows.iter()
                    .filter(|((p, k), v)| {
                        (all_partitions || *p == partition)
                            && v.iter().any(|&b| b != 0)
                            && k.first() == key_type.first()
                    })
                    .map(|((p, k), v)| {
                        vec![
                            Value::Blob(p.clone()),
                            Value::Blob(k.clone()),
                            Value::Blob(v.clone()),
                        ]
                    })
                    .collect()
            } else {
                panic!("unexpected query sql: {sql}");
            }
        }

        fn execute_sync(&self, sql: &str, params: &[Value]) -> u64 {
            self.write_calls.fetch_add(1, Ordering::SeqCst);
            let mut rows = self.rows.lock().unwrap();
            if sql == STORE_SQL {
                let key = (Self::blob(&params[0]), Self::blob(&params[1]));
                rows.insert(key, Self::blob(&params[2]));
                1
            } else if sql == DELETE_SQL {
                let key = (Self::blob(&params[0]), Self::blob(&params[1]));
                u64::from(rows.remove(&key).is_some())
            } else {
                panic!("unexpected execute sql: {sql}");
            }
        }
    }

    struct InMemoryTx {
        db: Arc<InMemoryTurso>,
        pending: Mutex<Vec<(String, TursoValues)>>,
    }

    #[async_trait]
    impl TursoTransaction for InMemoryTx {
        async fn execute(&self, sql: &str, parameters: TursoValues) -> Result<u64, TursoError> {
            self.pending
                .lock()
                .unwrap()
                .push((sql.to_string(), parameters));
            Ok(1)
        }

        async fn query(
            &self,
            sql: &str,
            parameters: TursoValues,
        ) -> Result<Vec<TursoRow>, TursoError> {
            Ok(self.db.query_sync(sql, &parameters))
        }

        async fn commit(self: Box<Self>) -> Result<(), TursoError> {
            let pending = std::mem::take(&mut *self.pending.lock().unwrap());
            for (sql, params) in pending {
                self.db.execute_sync(&sql, &params);
            }
            Ok(())
        }

        async fn rollback(self: Box<Self>) -> Result<(), TursoError> {
            self.pending.lock().unwrap().clear();
            Ok(())
        }
    }

    #[async_trait]
    impl TursoExecutor for InMemoryTurso {
        async fn execute(&self, sql: &str, parameters: TursoValues) -> Result<u64, TursoError> {
            Ok(self.execute_sync(sql, &parameters))
        }

        async fn query(
            &self,
            sql: &str,
            parameters: TursoValues,
        ) -> Result<Vec<TursoRow>, TursoError> {
            Ok(self.query_sync(sql, &parameters))
        }

        async fn batch(&self, _sql: &str) -> Result<(), TursoError> {
            Ok(())
        }

        async fn begin_immediate(&self) -> Result<Box<dyn TursoTransaction>, TursoError> {
            self.begin_calls.fetch_add(1, Ordering::SeqCst);
            if *self.fail_next_begin_disconnected.lock().unwrap() {
                *self.fail_next_begin_disconnected.lock().unwrap() = false;
                return Err(TursoError::new(
                    TursoErrorKind::Disconnected,
                    "simulated disconnect",
                ));
            }
            let remaining = self.busy_begins_remaining.load(Ordering::SeqCst);
            if remaining > 0 {
                self.busy_begins_remaining.fetch_sub(1, Ordering::SeqCst);
                return Err(TursoError::new(TursoErrorKind::SlowDown, "SQLITE_BUSY"));
            }
            Ok(Box::new(InMemoryTx {
                db: Arc::new(InMemoryTurso {
                    rows: Mutex::new(BTreeMap::new()),
                    ..Default::default()
                }),
                pending: Mutex::new(Vec::new()),
            }))
        }
    }

    struct SharedInMemoryTurso(Arc<InMemoryTurso>);

    #[async_trait]
    impl TursoExecutor for SharedInMemoryTurso {
        async fn execute(&self, sql: &str, parameters: TursoValues) -> Result<u64, TursoError> {
            self.0.execute(sql, parameters).await
        }

        async fn query(
            &self,
            sql: &str,
            parameters: TursoValues,
        ) -> Result<Vec<TursoRow>, TursoError> {
            self.0.query(sql, parameters).await
        }

        async fn batch(&self, sql: &str) -> Result<(), TursoError> {
            self.0.batch(sql).await
        }

        async fn begin_immediate(&self) -> Result<Box<dyn TursoTransaction>, TursoError> {
            self.0.begin_calls.fetch_add(1, Ordering::SeqCst);
            if *self.0.fail_next_begin_disconnected.lock().unwrap() {
                *self.0.fail_next_begin_disconnected.lock().unwrap() = false;
                return Err(TursoError::new(
                    TursoErrorKind::Disconnected,
                    "simulated disconnect",
                ));
            }
            let remaining = self.0.busy_begins_remaining.load(Ordering::SeqCst);
            if remaining > 0 {
                self.0.busy_begins_remaining.fetch_sub(1, Ordering::SeqCst);
                return Err(TursoError::new(TursoErrorKind::SlowDown, "SQLITE_BUSY"));
            }
            Ok(Box::new(InMemoryTx {
                db: self.0.clone(),
                pending: Mutex::new(Vec::new()),
            }))
        }
    }

    fn hash(seed: u8) -> Hash {
        Hash::from([seed; 32])
    }

    fn partition(seed: u8) -> Partition {
        Partition::from([seed; 16])
    }

    fn test_store() -> (Arc<InMemoryTurso>, Arc<CloudflareMutableStore>) {
        let db = Arc::new(InMemoryTurso::default());
        let limits = TursoLimits::new(
            Duration::from_secs(5),
            crate::turso::TursoRetry::new(1, 5, 3),
        );
        let store = Arc::new(CloudflareMutableStore::new(
            Arc::new(SharedInMemoryTurso(db.clone())),
            limits,
        ));
        (db, store)
    }

    #[test]
    fn a_swap_reads_through_the_same_filter_as_a_load() {
        // A row holding a zero value must look absent to the swap as well as to the load, or the
        // swap would report a current value that no reader can see.
        assert!(LOAD_SQL.contains("value <> zeroblob(32)"));
        assert!(LIST_SQL.contains("value <> zeroblob(32)"));
    }

    #[test]
    fn a_list_cursor_is_ordered_the_way_the_primary_key_is() {
        assert!(LIST_SQL.contains("(repository_id, key) > (?3, ?4)"));
        assert!(LIST_SQL.contains("ORDER BY repository_id, key"));
    }

    /// P2 (v0.14.0 contract): compare-and-swap to zero removes the key row completely so load
    /// returns `AddressNotFound`, list omits the key, and the underlying table holds zero rows.
    #[tokio::test]
    async fn cas_to_zero_removes_key_and_omits_from_list() {
        let (db, store) = test_store();
        let p = partition(1);
        let k = hash(2);
        let v = hash(3);

        store
            .clone()
            .store(p, k, v, KeyType::BranchId)
            .await
            .expect("store succeeds");

        let prev = store
            .clone()
            .compare_and_swap(p, k, v, Hash::default(), KeyType::BranchId)
            .await
            .expect("cas to zero succeeds");
        assert_eq!(prev, v);
        assert!(
            db.rows.lock().unwrap().is_empty(),
            "zero value must delete the row rather than store a zero blob"
        );
        assert!(matches!(
            store.clone().load(p, k, KeyType::BranchId).await,
            Err(StoreError::AddressNotFound(_))
        ));
        assert_eq!(
            store.stored_typed_key(k, KeyType::BranchId),
            typed_key(k, KeyType::BranchId)
        );
    }

    /// P2 (v0.14.0 contract): compare-and-swap on an absent key with non-zero expected refuses
    /// the swap, writes nothing, and answers zero.
    #[tokio::test]
    async fn cas_from_non_zero_on_absent_key_is_refused_and_answers_zero() {
        let (db, store) = test_store();
        let p = partition(1);
        let k = hash(4);

        let prev = store
            .clone()
            .compare_and_swap(p, k, hash(5), hash(6), KeyType::BranchId)
            .await
            .expect("refused cas is not an error");
        assert_eq!(prev, Hash::default());
        assert_eq!(db.write_calls.load(Ordering::SeqCst), 0);
        assert!(db.rows.lock().unwrap().is_empty());

        let prev_zero = store
            .clone()
            .compare_and_swap(p, k, hash(5), Hash::default(), KeyType::BranchId)
            .await
            .expect("refused cas-to-zero on absent key is not an error");
        assert_eq!(prev_zero, Hash::default());
        assert_eq!(db.write_calls.load(Ordering::SeqCst), 0);
    }

    /// P2 (v0.14.0 contract): swap from zero to zero on absent key, and swap from held value to
    /// itself, write nothing and leave the table unchanged.
    #[tokio::test]
    async fn cas_to_same_value_writes_nothing_and_leaves_absent_absent() {
        let (db, store) = test_store();
        let p = partition(1);
        let k = hash(7);

        let prev = store
            .clone()
            .compare_and_swap(p, k, Hash::default(), Hash::default(), KeyType::BranchId)
            .await
            .expect("zero-to-zero cas succeeds");
        assert_eq!(prev, Hash::default());
        assert_eq!(db.begin_calls.load(Ordering::SeqCst), 0);
        assert_eq!(db.write_calls.load(Ordering::SeqCst), 0);
        assert!(db.rows.lock().unwrap().is_empty());

        let held = hash(8);
        store
            .clone()
            .store(p, k, held, KeyType::BranchId)
            .await
            .expect("store succeeds");
        let writes_before = db.write_calls.load(Ordering::SeqCst);

        let prev = store
            .clone()
            .compare_and_swap(p, k, held, held, KeyType::BranchId)
            .await
            .expect("same-value cas succeeds");
        assert_eq!(prev, held);
        assert_eq!(db.begin_calls.load(Ordering::SeqCst), 0);
        assert_eq!(db.write_calls.load(Ordering::SeqCst), writes_before);
    }

    /// Concurrent writers hitting `SQLITE_BUSY` (`SlowDown`) on `BEGIN IMMEDIATE` retry until
    /// they acquire the lock, while `Disconnected` is never retried.
    #[tokio::test]
    async fn cas_retries_slow_down_on_begin_immediate_but_never_disconnected() {
        let (db, store) = test_store();
        let p = partition(1);
        let k = hash(9);
        let v = hash(10);

        db.busy_begins_remaining.store(2, Ordering::SeqCst);
        let prev = store
            .clone()
            .compare_and_swap(p, k, Hash::default(), v, KeyType::BranchLatestPointer)
            .await
            .expect("busy begin_immediate retries and succeeds");
        assert_eq!(prev, Hash::default());
        assert_eq!(db.begin_calls.load(Ordering::SeqCst), 3);

        *db.fail_next_begin_disconnected.lock().unwrap() = true;
        let err = store
            .clone()
            .compare_and_swap(p, k, v, hash(11), KeyType::BranchLatestPointer)
            .await
            .expect_err("disconnected begin_immediate must not retry");
        assert!(matches!(err, StoreError::Disconnected(_)));
        assert_eq!(db.begin_calls.load(Ordering::SeqCst), 4);
    }

    /// How many times the listings under test ask again for a page whose answer is lost.
    const LISTING_RETRIES: usize = 3;

    /// Answers the first page of a listing with a full page of rows, and every query after it with
    /// an error of `kind`.
    struct ListingFailsAfterOnePage {
        kind: TursoErrorKind,
        queries: AtomicUsize,
    }

    #[async_trait]
    impl TursoExecutor for ListingFailsAfterOnePage {
        async fn execute(&self, _sql: &str, _parameters: TursoValues) -> Result<u64, TursoError> {
            unreachable!("a listing only queries")
        }

        async fn query(
            &self,
            _sql: &str,
            _parameters: TursoValues,
        ) -> Result<Vec<TursoRow>, TursoError> {
            if self.queries.fetch_add(1, Ordering::SeqCst) > 0 {
                return Err(TursoError::new(self.kind, "simulated page failure"));
            }
            Ok((0..LIST_PAGE_SIZE)
                .map(|_| {
                    vec![
                        partition_blob(partition(1)),
                        hash_blob(&hash(2)),
                        hash_blob(&hash(3)),
                    ]
                })
                .collect())
        }

        async fn batch(&self, _sql: &str) -> Result<(), TursoError> {
            unreachable!("a listing only queries")
        }

        async fn begin_immediate(&self) -> Result<Box<dyn TursoTransaction>, TursoError> {
            unreachable!("a listing only queries")
        }
    }

    /// Lists through an executor that fails every page after the first with `kind`, and returns how
    /// many pairs came before the error, the error, and how many queries the listing made.
    async fn list_until_failure(kind: TursoErrorKind) -> (usize, StoreError, usize) {
        let executor = Arc::new(ListingFailsAfterOnePage {
            kind,
            queries: AtomicUsize::new(0),
        });
        let store = Arc::new(CloudflareMutableStore::new(
            executor.clone(),
            TursoLimits::new(
                Duration::from_secs(5),
                crate::turso::TursoRetry::new(1, 5, LISTING_RETRIES),
            ),
        ));
        let mut items: Vec<_> = store
            .list(partition(1), KeyType::BranchId, ReadConsistency::Strong)
            .await
            .expect("a listing starts")
            .collect()
            .await;
        let error = items
            .pop()
            .expect("a listing that gave up is not empty")
            .expect_err("a listing that gave up ends with its error");
        assert!(items.iter().all(Result::is_ok));
        (items.len(), error, executor.queries.load(Ordering::SeqCst))
    }

    /// A page the server sheds is not asked for again, and ends the listing with `SlowDown` after
    /// the pairs already read.
    #[tokio::test]
    async fn a_shed_listing_ends_with_slow_down() {
        let (pairs, error, queries) = list_until_failure(TursoErrorKind::SlowDown).await;
        assert_eq!(pairs, LIST_PAGE_SIZE);
        assert!(matches!(error, StoreError::SlowDown(_)), "{error:?}");
        assert_eq!(queries, 2);
    }

    /// A page whose answer is lost is asked for again until its retries run out, and then ends the
    /// listing with `Disconnected` after the pairs already read.
    #[tokio::test]
    async fn a_listing_cut_off_ends_with_disconnected() {
        let (pairs, error, queries) = list_until_failure(TursoErrorKind::Disconnected).await;
        assert_eq!(pairs, LIST_PAGE_SIZE);
        assert!(matches!(error, StoreError::Disconnected(_)), "{error:?}");
        assert_eq!(queries, 2 + LISTING_RETRIES);
    }
}
