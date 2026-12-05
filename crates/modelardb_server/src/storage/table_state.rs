/* Copyright 2026 The ModelarDB Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Implementation of the state the [`StorageEngine`](super::StorageEngine) keeps for each table,
//! including the buffer of ingested data that has not yet been flushed to the local data folder,
//! and the map from the name of each table to its state.

use std::collections::HashSet;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use dashmap::DashMap;
use datafusion::arrow::compute;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::execution::memory_pool::MemoryReservation;
use modelardb_types::types::TableMetadata;
use tokio::sync::{Mutex, RwLock};

use crate::error::{Result, table_does_not_exist_error};

/// The number of rows that small batches of ingested data are concatenated into, so many small
/// inserts do not each keep their own arrays in memory. It is the default batch size of Apache
/// DataFusion, `datafusion.execution.batch_size`.
const PENDING_ROW_COUNT_THRESHOLD: usize = 8192;

/// The [`TableState`] of each table, shared by the components of the
/// [`StorageEngine`](super::StorageEngine). A [`TableState`] is only returned as a copy of its
/// [`Arc`], so the map is never locked while a [`TableState`] is used, e.g., while one of its locks
/// is awaited. Only [`Ingestion`](super::ingestion::Ingestion) adds tables, and only the
/// [`StorageEngine`](super::StorageEngine) removes them.
pub(super) struct TableStates {
    /// Map from the name of each table to its [`TableState`].
    table_states: DashMap<String, Arc<TableState>>,
}

impl TableStates {
    /// Create a new [`TableStates`] without any tables.
    pub(super) fn new() -> Self {
        Self {
            table_states: DashMap::new(),
        }
    }

    /// Return `true` if a table with `table_name` exists, otherwise `false`.
    pub(super) fn contains(&self, table_name: &str) -> bool {
        self.table_states.contains_key(table_name)
    }

    /// Return the [`TableState`] of the table with `table_name`. If the table does not exist,
    /// return [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(super) fn get(&self, table_name: &str) -> Result<Arc<TableState>> {
        self.table_states
            .get(table_name)
            .map(|table_state| table_state.clone())
            .ok_or_else(|| table_does_not_exist_error(table_name))
    }

    /// Return the [`TableState`] of each table.
    pub(super) fn all(&self) -> Vec<Arc<TableState>> {
        self.table_states
            .iter()
            .map(|table_state| table_state.value().clone())
            .collect()
    }

    /// Add `table_state` under the name of its table.
    pub(super) fn insert(&self, table_state: TableState) {
        let table_name = table_state.table_metadata.name.clone();
        self.table_states.insert(table_name, Arc::new(table_state));
    }

    /// Remove the [`TableState`] of the table with `table_name` if it exists.
    pub(super) fn remove(&self, table_name: &str) {
        self.table_states.remove(table_name);
    }
}

/// The state of a table in the [`StorageEngine`](super::StorageEngine). The locks must be taken in
/// the order `maintenance` and then `buffer`, and the locks of two tables must never be held at
/// the same time.
pub(super) struct TableState {
    /// Metadata of the table.
    pub(super) table_metadata: Arc<TableMetadata>,
    /// Data ingested into the table that has not yet been flushed to the local data folder.
    pub(super) buffer: RwLock<TableBuffer>,
    /// Lock taken by operations that remove files from the table in the local data folder, i.e.,
    /// compaction, transfer, OPTIMIZE, TRUNCATE, and DROP, as they conflict with each other. It
    /// holds the version of the table the periodic maintenance last checked for compaction, so the
    /// check is skipped until the table changes. A new optimize target file size is therefore only
    /// used for a table once the table version changes.
    pub(super) maintenance: Mutex<Option<u64>>,
    /// Whether the table has been dropped. It is set while both locks are held, so it can be read
    /// while holding either of them.
    dropped: AtomicBool,
}

impl TableState {
    /// Create a new [`TableState`] for the table with `table_metadata` with an empty buffer that
    /// reserves memory through `memory_reservation`.
    pub(super) fn new(
        table_metadata: Arc<TableMetadata>,
        memory_reservation: MemoryReservation,
    ) -> Self {
        Self {
            table_metadata,
            buffer: RwLock::new(TableBuffer::new(memory_reservation)),
            maintenance: Mutex::new(None),
            dropped: AtomicBool::new(false),
        }
    }

    /// Return `true` if the table has been dropped, otherwise `false`.
    pub(super) fn is_dropped(&self) -> bool {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Mark the table as dropped. Must only be called while holding both locks.
    pub(super) fn mark_as_dropped(&self) {
        self.dropped.store(true, Ordering::Relaxed);
    }
}

/// Buffer of data ingested into a table with the error bounds of the table applied. The memory used
/// by the buffer is reserved from the memory pool of the [`StorageEngine`](super::StorageEngine).
pub(super) struct TableBuffer {
    /// Batches of ingested data with at least [`PENDING_ROW_COUNT_THRESHOLD`] rows each.
    record_batches: Vec<RecordBatch>,
    /// Batches of ingested data with fewer than [`PENDING_ROW_COUNT_THRESHOLD`] rows in total. They
    /// are concatenated into one batch once they contain [`PENDING_ROW_COUNT_THRESHOLD`] rows.
    pending_record_batches: Vec<RecordBatch>,
    /// The number of rows in `pending_record_batches`.
    pending_row_count: usize,
    /// The number of bytes reserved for `pending_record_batches`.
    pending_memory_size: usize,
    /// The ids the write-ahead log gave the batches in the buffer.
    batch_ids: HashSet<u64>,
    /// Memory reserved for the batches in the buffer.
    memory_reservation: MemoryReservation,
    /// The time data was last appended to the buffer, or [`None`] if the buffer is empty.
    maybe_last_append: Option<Instant>,
}

impl TableBuffer {
    /// Create a new empty [`TableBuffer`] that reserves memory through `memory_reservation`.
    fn new(memory_reservation: MemoryReservation) -> Self {
        Self {
            record_batches: vec![],
            pending_record_batches: vec![],
            pending_row_count: 0,
            pending_memory_size: 0,
            batch_ids: HashSet::new(),
            memory_reservation,
            maybe_last_append: None,
        }
    }

    /// Return `true` if the buffer does not contain any data, otherwise `false`.
    pub(super) fn is_empty(&self) -> bool {
        self.maybe_last_append.is_none()
    }

    /// Return the number of bytes reserved for the data in the buffer.
    pub(super) fn memory_size(&self) -> usize {
        self.memory_reservation.size()
    }

    /// Return the time data was last appended to the buffer, or [`None`] if the buffer is empty.
    pub(super) fn maybe_last_append(&self) -> Option<Instant> {
        self.maybe_last_append
    }

    /// Reserve `memory_size` bytes for data that will be appended to the buffer. If the memory
    /// could not be reserved, return [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(super) fn try_reserve_memory(&mut self, memory_size: usize) -> Result<()> {
        self.memory_reservation
            .try_grow(memory_size)
            .map_err(|error| error.into())
    }

    /// Free `memory_size` bytes that were reserved with [`Self::try_reserve_memory()`] for a batch
    /// that is not appended to the buffer after all, e.g., because it could not be written to the
    /// write-ahead log. The memory reserved for appended batches is freed by [`Self::clear()`].
    pub(super) fn free_reserved_memory(&mut self, memory_size: usize) {
        self.memory_reservation.shrink(memory_size);
    }

    /// Append `record_batch` to the buffer. `memory_size` bytes must have been reserved for it with
    /// [`Self::try_reserve_memory()`]. `maybe_batch_id` is the id the write-ahead log gave the
    /// batch if it was logged. If the pending batches could not be concatenated, return
    /// [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(super) fn append(
        &mut self,
        record_batch: RecordBatch,
        memory_size: usize,
        maybe_batch_id: Option<u64>,
    ) -> Result<()> {
        if let Some(batch_id) = maybe_batch_id {
            self.batch_ids.insert(batch_id);
        }

        self.maybe_last_append = Some(Instant::now());

        if record_batch.num_rows() >= PENDING_ROW_COUNT_THRESHOLD {
            self.record_batches.push(record_batch);
            return Ok(());
        }

        self.pending_row_count += record_batch.num_rows();
        self.pending_memory_size += memory_size;
        self.pending_record_batches.push(record_batch);

        if self.pending_row_count >= PENDING_ROW_COUNT_THRESHOLD {
            self.concatenate_pending_record_batches()?;
        }

        Ok(())
    }

    /// Concatenate the pending batches into one batch and update the reserved memory to match the
    /// size of the concatenated batch. If the batches could not be concatenated, return
    /// [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    fn concatenate_pending_record_batches(&mut self) -> Result<()> {
        let schema = self.pending_record_batches[0].schema();
        let record_batch = compute::concat_batches(&schema, &self.pending_record_batches)?;

        let memory_size = get_record_batch_memory_size(&record_batch);
        let new_memory_size = self.memory_size() - self.pending_memory_size + memory_size;
        self.memory_reservation.resize(new_memory_size);

        self.record_batches.push(record_batch);
        self.pending_record_batches.clear();
        self.pending_row_count = 0;
        self.pending_memory_size = 0;

        Ok(())
    }

    /// Return all the batches in the buffer, including the pending batches.
    pub(super) fn record_batches(&mut self) -> &[RecordBatch] {
        // The pending batches are moved without being concatenated since the buffer is about to be
        // flushed, and their memory is still reserved by the buffer.
        self.record_batches.append(&mut self.pending_record_batches);
        self.pending_row_count = 0;
        self.pending_memory_size = 0;

        &self.record_batches
    }

    /// Return the ids the write-ahead log gave the batches in the buffer.
    pub(super) fn batch_ids(&self) -> &HashSet<u64> {
        &self.batch_ids
    }

    /// Remove all data from the buffer, free the memory reserved for it, and return the ids the
    /// write-ahead log gave the removed batches.
    pub(super) fn clear(&mut self) -> HashSet<u64> {
        self.record_batches.clear();
        self.pending_record_batches.clear();
        self.pending_row_count = 0;
        self.pending_memory_size = 0;
        self.memory_reservation.free();
        self.maybe_last_append = None;

        mem::take(&mut self.batch_ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
    use modelardb_test::table;

    use crate::storage::memory_pool::ResizableMemoryPool;

    const POOL_SIZE: usize = 1024 * 1024 * 1024;

    // Tests for TableStates.
    #[test]
    fn test_insert_and_get_table_state() {
        let table_states = TableStates::new();
        let (_memory_pool, table_state) = create_table_state();

        table_states.insert(table_state);

        assert!(table_states.contains(table::TABLE_NAME));
        assert_eq!(
            table_states
                .get(table::TABLE_NAME)
                .unwrap()
                .table_metadata
                .name,
            table::TABLE_NAME
        );
        assert_eq!(table_states.all().len(), 1);
    }

    #[test]
    fn test_get_missing_table_state() {
        let table_states = TableStates::new();

        let result = table_states.get(table::TABLE_NAME);

        assert_eq!(
            result.err().unwrap().to_string(),
            format!(
                "Invalid Argument Error: Table with name '{}' does not exist.",
                table::TABLE_NAME
            )
        );
    }

    #[test]
    fn test_remove_table_state() {
        let table_states = TableStates::new();
        let (_memory_pool, table_state) = create_table_state();
        table_states.insert(table_state);

        table_states.remove(table::TABLE_NAME);

        assert!(!table_states.contains(table::TABLE_NAME));
        assert!(table_states.all().is_empty());
    }

    // Tests for TableState.
    #[test]
    fn test_mark_as_dropped() {
        let (_memory_pool, table_state) = create_table_state();
        assert!(!table_state.is_dropped());

        table_state.mark_as_dropped();

        assert!(table_state.is_dropped());
    }

    // Tests for TableBuffer.
    #[tokio::test]
    async fn test_new_buffer_is_empty() {
        let (memory_pool, table_state) = create_table_state();
        let buffer = table_state.buffer.read().await;

        assert!(buffer.is_empty());
        assert!(buffer.maybe_last_append().is_none());
        assert_eq!(buffer.memory_size(), 0);
        assert_eq!(memory_pool.reserved(), 0);
    }

    #[tokio::test]
    async fn test_try_reserve_more_memory_than_available() {
        let (_memory_pool, table_state) = create_table_state();
        let mut buffer = table_state.buffer.write().await;

        assert!(buffer.try_reserve_memory(POOL_SIZE + 1).is_err());
        assert_eq!(buffer.memory_size(), 0);
    }

    #[tokio::test]
    async fn test_free_reserved_memory() {
        let (memory_pool, table_state) = create_table_state();
        let mut buffer = table_state.buffer.write().await;

        buffer.try_reserve_memory(1024).unwrap();

        assert_eq!(buffer.memory_size(), 1024);
        assert_eq!(memory_pool.reserved(), 1024);

        buffer.free_reserved_memory(1024);

        assert_eq!(buffer.memory_size(), 0);
        assert_eq!(memory_pool.reserved(), 0);
    }

    #[tokio::test]
    async fn test_append_large_record_batch() {
        let (memory_pool, table_state) = create_table_state();
        let mut buffer = table_state.buffer.write().await;

        let record_batch = table::table_record_batch(PENDING_ROW_COUNT_THRESHOLD);
        append_record_batch(&mut buffer, record_batch.clone(), Some(0));

        assert!(!buffer.is_empty());
        assert!(buffer.maybe_last_append().is_some());
        assert_eq!(buffer.record_batches.len(), 1);
        assert!(buffer.pending_record_batches.is_empty());
        assert_eq!(buffer.batch_ids(), &HashSet::from([0]));
        assert_eq!(
            buffer.memory_size(),
            get_record_batch_memory_size(&record_batch)
        );
        assert_eq!(memory_pool.reserved(), buffer.memory_size());
    }

    #[tokio::test]
    async fn test_append_small_record_batch() {
        let (memory_pool, table_state) = create_table_state();
        let mut buffer = table_state.buffer.write().await;

        let record_batch = table::table_record_batch(PENDING_ROW_COUNT_THRESHOLD - 1);
        append_record_batch(&mut buffer, record_batch.clone(), None);

        assert!(!buffer.is_empty());
        assert!(buffer.record_batches.is_empty());
        assert_eq!(buffer.pending_record_batches.len(), 1);
        assert_eq!(buffer.pending_row_count, PENDING_ROW_COUNT_THRESHOLD - 1);
        assert!(buffer.batch_ids().is_empty());
        assert_eq!(memory_pool.reserved(), buffer.memory_size());
    }

    #[tokio::test]
    async fn test_concatenate_small_record_batches() {
        let (memory_pool, table_state) = create_table_state();
        let mut buffer = table_state.buffer.write().await;

        let record_batch = table::table_record_batch(PENDING_ROW_COUNT_THRESHOLD / 4);
        for batch_id in 0..4 {
            append_record_batch(&mut buffer, record_batch.clone(), Some(batch_id));
        }

        // The four small batches should be concatenated into one batch.
        assert_eq!(buffer.record_batches.len(), 1);
        assert_eq!(
            buffer.record_batches[0].num_rows(),
            PENDING_ROW_COUNT_THRESHOLD
        );
        assert!(buffer.pending_record_batches.is_empty());
        assert_eq!(buffer.pending_row_count, 0);
        assert_eq!(buffer.batch_ids(), &HashSet::from([0, 1, 2, 3]));

        // The reserved memory should match the concatenated batch.
        assert_eq!(
            buffer.memory_size(),
            get_record_batch_memory_size(&buffer.record_batches[0])
        );
        assert_eq!(memory_pool.reserved(), buffer.memory_size());
    }

    #[tokio::test]
    async fn test_record_batches_include_pending_record_batches() {
        let (_memory_pool, table_state) = create_table_state();
        let mut buffer = table_state.buffer.write().await;

        let large_record_batch = table::table_record_batch(PENDING_ROW_COUNT_THRESHOLD);
        let small_record_batch = table::table_record_batch(1);
        append_record_batch(&mut buffer, large_record_batch.clone(), None);
        append_record_batch(&mut buffer, small_record_batch.clone(), None);

        assert_eq!(
            buffer.record_batches(),
            &[large_record_batch, small_record_batch]
        );
        assert!(buffer.pending_record_batches.is_empty());
    }

    #[tokio::test]
    async fn test_clear() {
        let (memory_pool, table_state) = create_table_state();
        let mut buffer = table_state.buffer.write().await;

        append_record_batch(&mut buffer, table::table_record_batch(1), Some(0));
        append_record_batch(
            &mut buffer,
            table::table_record_batch(PENDING_ROW_COUNT_THRESHOLD),
            Some(1),
        );

        let batch_ids = buffer.clear();

        assert_eq!(batch_ids, HashSet::from([0, 1]));
        assert!(buffer.is_empty());
        assert!(buffer.record_batches().is_empty());
        assert!(buffer.pending_record_batches.is_empty());
        assert_eq!(buffer.pending_row_count, 0);
        assert_eq!(buffer.pending_memory_size, 0);
        assert_eq!(buffer.maybe_last_append(), None);
        assert!(buffer.batch_ids().is_empty());
        assert_eq!(buffer.memory_size(), 0);
        assert_eq!(memory_pool.reserved(), 0);
    }

    /// Reserve memory for `record_batch` and append it to `buffer` with `maybe_batch_id`.
    fn append_record_batch(
        buffer: &mut TableBuffer,
        record_batch: RecordBatch,
        maybe_batch_id: Option<u64>,
    ) {
        let memory_size = get_record_batch_memory_size(&record_batch);
        buffer.try_reserve_memory(memory_size).unwrap();
        buffer
            .append(record_batch, memory_size, maybe_batch_id)
            .unwrap();
    }

    /// Create a [`ResizableMemoryPool`] and a [`TableState`] for the table created by
    /// [`table::TABLE_SQL`] whose buffer reserves memory from the pool.
    fn create_table_state() -> (Arc<ResizableMemoryPool>, TableState) {
        let memory_pool = Arc::new(ResizableMemoryPool::new(POOL_SIZE));
        let dyn_memory_pool: Arc<dyn MemoryPool> = memory_pool.clone();
        let memory_reservation = MemoryConsumer::new(table::TABLE_NAME).register(&dyn_memory_pool);

        let table_state = TableState::new(Arc::new(table::table_metadata()), memory_reservation);

        (memory_pool, table_state)
    }
}
