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

//! Implementation of [`Ingestion`], which ingests data into the tables. The data has the error
//! bounds of its table applied, is appended to the write-ahead log if it is enabled, and is
//! buffered in memory until the table's buffer is flushed to the local data folder.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use modelardb_storage::data_folder::DataFolder;
use modelardb_storage::write_ahead_log::WriteAheadLog;
use modelardb_types::types::TableMetadata;
use tokio::sync::{RwLock, RwLockWriteGuard};
use tracing::{error, warn};

use crate::error::{ModelarDbServerError, Result, table_does_not_exist_error};
use crate::storage::memory_pool::ResizableMemoryPool;
use crate::storage::table_state::{TableBuffer, TableState, TableStates};

/// Ingests data into the tables in the local data folder. The data is appended to the write-ahead
/// log if it is enabled and buffered in memory until a table's buffer is flushed to the local data
/// folder. The data in memory is not read by queries.
pub(super) struct Ingestion {
    /// The data folder that ingested data is flushed to.
    local_data_folder: Arc<DataFolder>,
    /// The state of each table in the local data folder.
    table_states: Arc<TableStates>,
    /// Pool that the buffers reserve memory for ingested data from.
    memory_pool: Arc<ResizableMemoryPool>,
    /// The number of bytes a table's buffer can hold before it is flushed.
    buffer_size_threshold_in_bytes: AtomicU64,
    /// Write-ahead log that ingested data is appended to before it is buffered, if it is enabled.
    maybe_write_ahead_log: Option<RwLock<WriteAheadLog>>,
    /// Whether [`Ingestion::close()`] has been called. Data is rejected once it is `true`, so no
    /// data is ingested after the final flush and then lost when the server terminates.
    closed: AtomicBool,
}

impl Ingestion {
    /// Create a new [`Ingestion`] for the tables in `local_data_folder` and insert a [`TableState`]
    /// for each table into the shared `table_states`. The states are created here since each
    /// table's buffer reserves memory from the pool owned by the [`Ingestion`]. Ingested data is
    /// appended to `maybe_write_ahead_log` if it is given. The buffers reserve memory as data is
    /// appended to them, up to `ingested_reserved_memory_in_bytes` bytes together, and a table's
    /// buffer is flushed once it holds `buffer_size_threshold_in_bytes` bytes. If the metadata of
    /// the tables could not be read, return [`ModelarDbServerError`].
    pub(super) async fn try_new(
        local_data_folder: Arc<DataFolder>,
        table_states: Arc<TableStates>,
        maybe_write_ahead_log: Option<WriteAheadLog>,
        ingested_reserved_memory_in_bytes: u64,
        buffer_size_threshold_in_bytes: u64,
    ) -> Result<Self> {
        let memory_pool = Arc::new(ResizableMemoryPool::new(
            ingested_reserved_memory_in_bytes as usize,
        ));

        for table_metadata in local_data_folder.table_metadata().await? {
            let memory_reservation = memory_reservation(&memory_pool, &table_metadata.name);
            table_states.insert(TableState::new(table_metadata, memory_reservation));
        }

        Ok(Self {
            local_data_folder,
            table_states,
            memory_pool,
            buffer_size_threshold_in_bytes: AtomicU64::new(buffer_size_threshold_in_bytes),
            maybe_write_ahead_log: maybe_write_ahead_log.map(RwLock::new),
            closed: AtomicBool::new(false),
        })
    }

    /// Add the table with `table_metadata` and create its log in the write-ahead log if it is
    /// enabled. If the table already exists or its log could not be created, return
    /// [`ModelarDbServerError`].
    pub(super) async fn create_table(&self, table_metadata: Arc<TableMetadata>) -> Result<()> {
        let table_name = &table_metadata.name;

        if self.table_states.contains(table_name) {
            return Err(ModelarDbServerError::InvalidArgument(format!(
                "Table with name '{table_name}' already exists."
            )));
        }

        if let Some(write_ahead_log) = &self.maybe_write_ahead_log {
            write_ahead_log
                .write()
                .await
                .create_table_log(&table_metadata)
                .await?;
        }

        let memory_reservation = memory_reservation(&self.memory_pool, table_name);
        self.table_states
            .insert(TableState::new(table_metadata, memory_reservation));

        Ok(())
    }

    /// Ingest `record_batch` into the table with `table_name`. `record_batch` must have the stored
    /// schema of the table. The error bounds of the table are applied to the data, `record_batch`
    /// is appended to the write-ahead log if it is enabled, and the data is buffered until the
    /// table's buffer is flushed. If the table does not exist, the [`Ingestion`] is closed,
    /// `record_batch` has another schema, `record_batch` is larger than the memory reserved for
    /// ingested data, the error bounds could not be applied, the data could not be logged, or a
    /// buffer could not be flushed to free memory, return [`ModelarDbServerError`].
    pub(super) async fn ingest(&self, table_name: &str, record_batch: RecordBatch) -> Result<()> {
        let table_state = self.table_states.get(table_name)?;

        // Empty batches are skipped, since they would be logged and kept in the buffer without
        // using memory, so many of them could grow the buffer without it ever being flushed.
        if record_batch.num_rows() == 0 {
            return Ok(());
        }

        self.ingest_into_table(&table_state, record_batch, None)
            .await
    }

    /// Ingest `record_batch` into the table with `table_state` as described in
    /// [`Ingestion::ingest()`]. If `maybe_replayed_batch_id` is [`Some`], `record_batch` is being
    /// replayed from the write-ahead log with that batch id, so it is not appended to the
    /// write-ahead log again.
    async fn ingest_into_table(
        &self,
        table_state: &TableState,
        record_batch: RecordBatch,
        maybe_replayed_batch_id: Option<u64>,
    ) -> Result<()> {
        let table_metadata = &table_state.table_metadata;
        let table_name = &table_metadata.name;

        if *record_batch.schema() != *table_metadata.stored_schema {
            return Err(ModelarDbServerError::InvalidArgument(format!(
                "The data does not match the schema of the table '{table_name}'."
            )));
        }

        // The error bounds are applied before the data is logged, so data they cannot be applied to
        // is never logged and replayed. The write-ahead log stores the data without them since the
        // error bounds are applied again when the data is replayed.
        let bounded_record_batch =
            modelardb_compression::apply_error_bounds(table_metadata, record_batch.clone())?;
        let memory_size = get_record_batch_memory_size(&bounded_record_batch);

        let mut buffer = self.reserve_memory(table_state, memory_size).await?;

        let maybe_batch_id = if maybe_replayed_batch_id.is_some() {
            maybe_replayed_batch_id
        } else {
            match self
                .append_to_write_ahead_log(table_name, &record_batch)
                .await
            {
                Ok(maybe_batch_id) => maybe_batch_id,
                Err(error) => {
                    buffer.free_reserved_memory(memory_size);
                    return Err(error);
                }
            }
        };

        buffer.append(bounded_record_batch, memory_size, maybe_batch_id)?;

        if buffer.memory_size() as u64 >= self.buffer_size_threshold_in_bytes() {
            // The error is only logged since the data has been ingested. It stays in the buffer and
            // is flushed the next time the buffer is flushed.
            if let Err(error) = self.flush_table_buffer(table_name, &mut buffer).await {
                error!("Failed to flush the buffer of the table '{table_name}' due to: {error}");
            }
        }

        Ok(())
    }

    /// Reserve `memory_size` bytes for data that will be appended to the buffer of the table with
    /// `table_state` and return the buffer locked for writing. If there is not enough memory, the
    /// buffer appended to the longest time ago is flushed until there is. The buffer is not locked
    /// while waiting for memory. If the table has been dropped, the [`Ingestion`] is closed,
    /// `memory_size` is larger than the memory reserved for ingested data, or a buffer could not be
    /// flushed, return [`ModelarDbServerError`].
    async fn reserve_memory<'a>(
        &self,
        table_state: &'a TableState,
        memory_size: usize,
    ) -> Result<RwLockWriteGuard<'a, TableBuffer>> {
        loop {
            let pool_size = self.memory_pool.pool_size();
            if memory_size > pool_size {
                return Err(ModelarDbServerError::InvalidArgument(format!(
                    "The data uses {memory_size} bytes, but only {pool_size} bytes are reserved \
                     for ingested data."
                )));
            }

            let mut buffer = table_state.buffer.write().await;

            if table_state.is_dropped() {
                return Err(table_does_not_exist_error(&table_state.table_metadata.name));
            }

            // The flag is checked while the buffer is locked, so the data is either appended before
            // Ingestion::close() flushes the buffer or rejected.
            if self.closed.load(Ordering::Relaxed) {
                return Err(ModelarDbServerError::InvalidState(
                    "Data cannot be ingested since the storage engine is closed.".to_owned(),
                ));
            }

            if buffer.try_reserve_memory(memory_size).is_ok() {
                return Ok(buffer);
            }

            // The buffer is unlocked before flushing, since the flush locks every buffer, including
            // this one, and would otherwise wait for this lock forever.
            drop(buffer);

            // If no buffer contains data, the memory is held by other tasks that have reserved it
            // but not appended their data yet, or it has just been freed by a flush in another
            // task. The task yields to let the other tasks run before trying again.
            if !self.flush_least_recently_appended_buffer().await? {
                tokio::task::yield_now().await;
            }
        }
    }

    /// Append `record_batch` to the log of the table with `table_name` in the write-ahead log and
    /// return the batch id it was given. If the write-ahead log is disabled, [`None`] is returned.
    /// If `record_batch` could not be appended, return [`ModelarDbServerError`].
    async fn append_to_write_ahead_log(
        &self,
        table_name: &str,
        record_batch: &RecordBatch,
    ) -> Result<Option<u64>> {
        if let Some(write_ahead_log) = &self.maybe_write_ahead_log {
            // A read lock is used since the table log is locked internally before it is appended
            // to.
            let batch_id = write_ahead_log
                .read()
                .await
                .append_to_table_log(table_name, record_batch)?;

            Ok(Some(batch_id))
        } else {
            Ok(None)
        }
    }

    /// Stop ingesting data and flush the buffers of all tables to the local data folder. Data
    /// ingested after this is called is rejected, so all data ingested successfully is flushed. If
    /// a buffer could not be flushed, return [`ModelarDbServerError`].
    pub(super) async fn close(&self) -> Result<()> {
        // The flag is set before the buffers are flushed, so data appended to a buffer before it is
        // flushed is written, and data ingested after it is flushed sees the flag.
        self.closed.store(true, Ordering::Relaxed);
        self.flush().await
    }

    /// Flush the buffers of all tables to the local data folder. If a buffer could not be flushed,
    /// return [`ModelarDbServerError`].
    pub(super) async fn flush(&self) -> Result<()> {
        for table_state in self.table_states.all() {
            let mut buffer = table_state.buffer.write().await;
            self.flush_table_buffer(&table_state.table_metadata.name, &mut buffer)
                .await?;
        }

        Ok(())
    }

    /// Flush the buffer that was appended to the longest time ago. The buffers are locked one at a
    /// time while the buffer to flush is found. Returns `true` if a buffer was flushed and `false`
    /// if all buffers are empty. If the buffer could not be flushed, return
    /// [`ModelarDbServerError`].
    async fn flush_least_recently_appended_buffer(&self) -> Result<bool> {
        let mut maybe_least_recently_appended: Option<(Instant, Arc<TableState>)> = None;

        for table_state in self.table_states.all() {
            let maybe_last_append = table_state.buffer.read().await.maybe_last_append();

            if let Some(last_append) = maybe_last_append
                && maybe_least_recently_appended
                    .as_ref()
                    .is_none_or(|(least_recent_append, _)| last_append < *least_recent_append)
            {
                maybe_least_recently_appended = Some((last_append, table_state));
            }
        }

        if let Some((_last_append, table_state)) = maybe_least_recently_appended {
            let mut buffer = table_state.buffer.write().await;
            self.flush_table_buffer(&table_state.table_metadata.name, &mut buffer)
                .await?;

            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Write the data in `buffer` of the table with `table_name` to the local data folder in a
    /// single commit, clear the buffer, and mark its batches as persisted in the write-ahead log if
    /// it is enabled. If the data could not be written, the buffer is not changed and
    /// [`ModelarDbServerError`] is returned.
    async fn flush_table_buffer(&self, table_name: &str, buffer: &mut TableBuffer) -> Result<()> {
        if buffer.is_empty() {
            return Ok(());
        }

        let batch_ids = buffer.batch_ids().clone();
        self.local_data_folder
            .write_record_batches(table_name, buffer.record_batches(), batch_ids.clone())
            .await?;

        // The buffer is cleared as soon as the data has been written, so it is never written twice.
        buffer.clear();

        if let Some(write_ahead_log) = &self.maybe_write_ahead_log
            && !batch_ids.is_empty()
        {
            // The error is only logged since the data has been written. The batch ids are in the
            // commit metadata, so the write-ahead log finds them when the server is started again.
            if let Err(error) = write_ahead_log
                .read()
                .await
                .mark_batches_as_persisted_in_table_log(table_name, batch_ids)
            {
                warn!(
                    "Failed to mark batches as persisted for the table '{table_name}' due to: {error}"
                );
            }
        }

        Ok(())
    }

    /// Ingest the batches in the write-ahead log that have not been persisted to the local data
    /// folder, so data that was ingested but not flushed before the server terminated is not lost.
    /// The error bounds are applied to the data again since the write-ahead log stores it without
    /// them. Must be called before data is ingested. If the batches could not be read or ingested,
    /// return [`ModelarDbServerError`].
    pub(super) async fn replay_write_ahead_log(&self) -> Result<()> {
        let Some(write_ahead_log) = &self.maybe_write_ahead_log else {
            warn!("WAL is disabled.");
            return Ok(());
        };

        for table_state in self.table_states.all() {
            let table_name = &table_state.table_metadata.name;

            let unpersisted_batches = write_ahead_log
                .read()
                .await
                .unpersisted_batches_in_table_log(table_name)?;

            if !unpersisted_batches.is_empty() {
                warn!(
                    table = %table_name,
                    batch_count = unpersisted_batches.len(),
                    "Replaying unpersisted batches for table."
                );
            }

            for (batch_id, batch) in unpersisted_batches {
                self.ingest_into_table(&table_state, batch, Some(batch_id))
                    .await?;
            }
        }

        Ok(())
    }

    /// Delete the unflushed data of the table with `table_name`, so it is neither flushed nor
    /// replayed. The data is cleared from `buffer`, which the caller must have locked for writing.
    /// If the write-ahead log is enabled, the table's log in it is truncated. If the log could not
    /// be truncated, return [`ModelarDbServerError`].
    pub(super) async fn truncate_unflushed_data(
        &self,
        table_name: &str,
        buffer: &mut TableBuffer,
    ) -> Result<()> {
        buffer.clear();

        if let Some(write_ahead_log) = &self.maybe_write_ahead_log {
            // A read lock is used since the table log is locked internally before it is truncated.
            write_ahead_log
                .read()
                .await
                .truncate_table_log(table_name)?;
        }

        Ok(())
    }

    /// Delete the unflushed data of the table with `table_name`, so it is neither flushed nor
    /// replayed. The data is cleared from `buffer`, which the caller must have locked for writing.
    /// If the write-ahead log is enabled, the table's log is removed from it. If the log could not
    /// be removed, return [`ModelarDbServerError`].
    pub(super) async fn drop_unflushed_data(
        &self,
        table_name: &str,
        buffer: &mut TableBuffer,
    ) -> Result<()> {
        buffer.clear();

        if let Some(write_ahead_log) = &self.maybe_write_ahead_log {
            write_ahead_log.write().await.remove_table_log(table_name)?;
        }

        Ok(())
    }

    /// Return the amount of memory currently used for storing ingested data in bytes.
    pub(super) fn ingested_used_memory_in_bytes(&self) -> u64 {
        self.memory_pool.reserved() as u64
    }

    /// Set the amount of memory for storing ingested data to `new_value` bytes. If the memory
    /// currently used is above the new value, buffers are flushed when more memory is needed.
    pub(super) fn set_ingested_reserved_memory_in_bytes(&self, new_value: u64) {
        self.memory_pool.set_pool_size(new_value as usize);
    }

    /// Return the number of bytes a table's buffer can hold before it is flushed.
    fn buffer_size_threshold_in_bytes(&self) -> u64 {
        self.buffer_size_threshold_in_bytes.load(Ordering::Relaxed)
    }

    /// Set the number of bytes a table's buffer can hold before it is flushed to `new_value`. The
    /// new value takes effect the next time data is ingested into each table.
    pub(super) fn set_buffer_size_threshold_in_bytes(&self, new_value: u64) {
        self.buffer_size_threshold_in_bytes
            .store(new_value, Ordering::Relaxed);
    }

    /// Set the segment size threshold of the write-ahead log to `new_value`. The new value applies
    /// to the log of each table and is used the next time data is appended to it. If the
    /// write-ahead log is disabled, return [`ModelarDbServerError`].
    pub(super) async fn set_segment_size_threshold_in_bytes(&self, new_value: u64) -> Result<()> {
        let write_ahead_log = self.maybe_write_ahead_log.as_ref().ok_or_else(|| {
            ModelarDbServerError::InvalidState(
                "Cannot set segment size threshold when WAL is disabled.".to_owned(),
            )
        })?;

        write_ahead_log
            .write()
            .await
            .set_segment_size_threshold_in_bytes(new_value);

        Ok(())
    }
}

/// Return a [`MemoryReservation`] for the table with `table_name` that reserves memory from
/// `memory_pool`.
fn memory_reservation(
    memory_pool: &Arc<ResizableMemoryPool>,
    table_name: &str,
) -> MemoryReservation {
    let memory_pool: Arc<dyn MemoryPool> = memory_pool.clone();
    MemoryConsumer::new(table_name).register(&memory_pool)
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::arrow::compute;
    use modelardb_test::table::{self, TABLE_NAME};
    use tempfile::TempDir;

    /// Number of rows in the batches ingested by [`ingest_record_batch()`].
    const ROW_COUNT: usize = 10;

    const SECOND_TABLE_NAME: &str = "second_test_table";

    // Tests for create_table().
    #[tokio::test]
    async fn test_create_table() {
        let (_temp_dir, ingestion) = create_ingestion().await;

        create_table(&ingestion, table::table_metadata()).await;

        assert!(ingestion.table_states.contains(TABLE_NAME));
        assert!(unpersisted_batches(&ingestion).await.is_empty());
    }

    #[tokio::test]
    async fn test_create_existing_table() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;

        let result = ingestion
            .create_table(Arc::new(table::table_metadata()))
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!("Invalid Argument Error: Table with name '{TABLE_NAME}' already exists.")
        );
    }

    // Tests for ingest().
    #[tokio::test]
    async fn test_ingest_buffers_data_until_flush() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;

        ingest_record_batch(&ingestion).await;

        // The data should be in the buffer and the write-ahead log, but not in the Delta Lake.
        assert!(read_record_batch(&ingestion, TABLE_NAME).await.is_none());
        assert_eq!(unpersisted_batches(&ingestion).await.len(), 1);
        assert!(ingestion.ingested_used_memory_in_bytes() > 0);

        ingestion.flush().await.unwrap();

        // The data should be in the Delta Lake and no longer in the buffer or the write-ahead log.
        assert_eq!(
            read_record_batch(&ingestion, TABLE_NAME).await.unwrap(),
            bounded_record_batch()
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());
        assert_eq!(ingestion.ingested_used_memory_in_bytes(), 0);
    }

    #[tokio::test]
    async fn test_ingest_into_missing_table() {
        let (_temp_dir, ingestion) = create_ingestion().await;

        let result = ingestion
            .ingest(TABLE_NAME, table::table_record_batch(ROW_COUNT))
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!("Invalid Argument Error: Table with name '{TABLE_NAME}' does not exist.")
        );
    }

    #[tokio::test]
    async fn test_ingest_into_dropped_table() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;
        let table_state = ingestion.table_states.get(TABLE_NAME).unwrap();

        // The table is marked as dropped with both locks held, like StorageEngine::drop_table().
        {
            let _maintenance = table_state.maintenance.lock().await;
            let _buffer = table_state.buffer.write().await;
            table_state.mark_as_dropped();
        }

        // Data waiting to be ingested into the table when it was dropped is rejected.
        let result = ingestion
            .ingest_into_table(&table_state, table::table_record_batch(ROW_COUNT), None)
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!("Invalid Argument Error: Table with name '{TABLE_NAME}' does not exist.")
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());
    }

    #[tokio::test]
    async fn test_ingest_after_close() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;

        ingestion.close().await.unwrap();

        let result = ingestion
            .ingest(TABLE_NAME, table::table_record_batch(ROW_COUNT))
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid State Error: Data cannot be ingested since the storage engine is closed."
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());
        assert_eq!(ingestion.ingested_used_memory_in_bytes(), 0);
    }

    #[tokio::test]
    async fn test_ingest_data_with_invalid_schema() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;

        let record_batch = table::table_record_batch(ROW_COUNT)
            .project(&[0, 2])
            .unwrap();
        let result = ingestion.ingest(TABLE_NAME, record_batch).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Invalid Argument Error: The data does not match the schema of the table \
                 '{TABLE_NAME}'."
            )
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());
        assert_eq!(ingestion.ingested_used_memory_in_bytes(), 0);
    }

    #[tokio::test]
    async fn test_ingest_empty_data() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;

        let record_batch = RecordBatch::new_empty(table::table_metadata().stored_schema);
        ingestion.ingest(TABLE_NAME, record_batch).await.unwrap();

        // The empty data should be neither logged nor buffered.
        assert!(unpersisted_batches(&ingestion).await.is_empty());
        assert_eq!(ingestion.ingested_used_memory_in_bytes(), 0);
    }

    #[tokio::test]
    async fn test_ingest_flushes_buffer_at_buffer_size_threshold() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;
        ingestion.set_buffer_size_threshold_in_bytes(1);

        ingest_record_batch(&ingestion).await;

        // The data should be flushed as soon as it is ingested.
        assert_eq!(
            read_record_batch(&ingestion, TABLE_NAME).await.unwrap(),
            bounded_record_batch()
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());
    }

    #[tokio::test]
    async fn test_ingest_flushes_least_recently_appended_buffer_when_memory_is_full() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;
        create_table(&ingestion, second_table_metadata()).await;

        // Only one batch fits in memory, so ingesting into the second table must flush the first.
        let memory_size = get_record_batch_memory_size(&bounded_record_batch());
        ingestion.set_ingested_reserved_memory_in_bytes(memory_size as u64);

        ingest_record_batch(&ingestion).await;
        assert!(read_record_batch(&ingestion, TABLE_NAME).await.is_none());

        ingestion
            .ingest(SECOND_TABLE_NAME, table::table_record_batch(ROW_COUNT))
            .await
            .unwrap();

        assert_eq!(
            read_record_batch(&ingestion, TABLE_NAME).await.unwrap(),
            bounded_record_batch()
        );
        assert!(
            read_record_batch(&ingestion, SECOND_TABLE_NAME)
                .await
                .is_none()
        );
        assert_eq!(
            ingestion.ingested_used_memory_in_bytes(),
            memory_size as u64
        );
    }

    #[tokio::test]
    async fn test_ingest_data_larger_than_reserved_memory() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;
        ingestion.set_ingested_reserved_memory_in_bytes(1);

        let result = ingestion
            .ingest(TABLE_NAME, table::table_record_batch(ROW_COUNT))
            .await;

        let memory_size = get_record_batch_memory_size(&bounded_record_batch());
        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Invalid Argument Error: The data uses {memory_size} bytes, but only 1 bytes are \
                 reserved for ingested data."
            )
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());
    }

    // Tests for close().
    #[tokio::test]
    async fn test_close() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;

        ingest_record_batch(&ingestion).await;
        ingestion.close().await.unwrap();

        assert_eq!(
            read_record_batch(&ingestion, TABLE_NAME).await.unwrap(),
            bounded_record_batch()
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());
        assert_eq!(ingestion.ingested_used_memory_in_bytes(), 0);
        assert!(ingestion.closed.load(Ordering::Relaxed));
    }

    // Tests for replay_write_ahead_log().
    #[tokio::test]
    async fn test_replay_write_ahead_log() {
        let (temp_dir, ingestion) = create_ingestion_with_table().await;

        // The data is not flushed before the ingestion is dropped, so it is only in the write-ahead
        // log.
        ingest_record_batch(&ingestion).await;
        drop(ingestion);

        let ingestion = open_ingestion(&temp_dir, true).await;
        assert!(read_record_batch(&ingestion, TABLE_NAME).await.is_none());
        assert_eq!(unpersisted_batches(&ingestion).await.len(), 1);

        ingestion.replay_write_ahead_log().await.unwrap();
        ingestion.flush().await.unwrap();

        // The error bounds should be applied to the replayed data exactly once.
        assert_eq!(
            read_record_batch(&ingestion, TABLE_NAME).await.unwrap(),
            bounded_record_batch()
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());
    }

    #[tokio::test]
    async fn test_replay_write_ahead_log_without_unpersisted_batches() {
        let (temp_dir, ingestion) = create_ingestion_with_table().await;

        ingest_record_batch(&ingestion).await;
        ingestion.flush().await.unwrap();
        drop(ingestion);

        let ingestion = open_ingestion(&temp_dir, true).await;
        assert_eq!(
            read_record_batch(&ingestion, TABLE_NAME).await.unwrap(),
            bounded_record_batch()
        );
        assert!(unpersisted_batches(&ingestion).await.is_empty());

        ingestion.replay_write_ahead_log().await.unwrap();
        ingestion.flush().await.unwrap();

        // The data that was already flushed should not be replayed.
        let (_version, file_sizes) = ingestion
            .local_data_folder
            .table_version_and_file_sizes(TABLE_NAME)
            .await
            .unwrap();

        assert_eq!(file_sizes.len(), 1);
    }

    // Tests for truncate_unflushed_data().
    #[tokio::test]
    async fn test_truncate_unflushed_data() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;
        let table_state = ingestion.table_states.get(TABLE_NAME).unwrap();

        ingest_record_batch(&ingestion).await;

        let mut buffer = table_state.buffer.write().await;
        ingestion
            .truncate_unflushed_data(TABLE_NAME, &mut buffer)
            .await
            .unwrap();

        assert!(buffer.is_empty());
        assert!(unpersisted_batches(&ingestion).await.is_empty());
        assert_eq!(ingestion.ingested_used_memory_in_bytes(), 0);
    }

    // Tests for drop_unflushed_data().
    #[tokio::test]
    async fn test_drop_unflushed_data() {
        let (_temp_dir, ingestion) = create_ingestion_with_table().await;
        let table_state = ingestion.table_states.get(TABLE_NAME).unwrap();

        ingest_record_batch(&ingestion).await;

        let mut buffer = table_state.buffer.write().await;
        ingestion
            .drop_unflushed_data(TABLE_NAME, &mut buffer)
            .await
            .unwrap();

        assert!(buffer.is_empty());
        assert_eq!(ingestion.ingested_used_memory_in_bytes(), 0);

        // The log of the table should be removed from the write-ahead log.
        let result = ingestion
            .maybe_write_ahead_log
            .as_ref()
            .unwrap()
            .read()
            .await
            .unpersisted_batches_in_table_log(TABLE_NAME);

        assert_eq!(
            result.unwrap_err().to_string(),
            format!("Invalid State Error: Table log for table '{TABLE_NAME}' does not exist.")
        );
    }

    // Tests for the settings.
    #[tokio::test]
    async fn test_set_ingested_reserved_memory_in_bytes() {
        let (_temp_dir, ingestion) = create_ingestion().await;

        ingestion.set_ingested_reserved_memory_in_bytes(1);

        assert_eq!(ingestion.memory_pool.pool_size(), 1);
    }

    #[tokio::test]
    async fn test_set_buffer_size_threshold_in_bytes() {
        let (_temp_dir, ingestion) = create_ingestion().await;

        ingestion.set_buffer_size_threshold_in_bytes(1);

        assert_eq!(ingestion.buffer_size_threshold_in_bytes(), 1);
    }

    #[tokio::test]
    async fn test_set_segment_size_threshold_in_bytes_without_write_ahead_log() {
        let temp_dir = tempfile::tempdir().unwrap();
        let ingestion = open_ingestion(&temp_dir, false).await;

        let result = ingestion.set_segment_size_threshold_in_bytes(1).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid State Error: Cannot set segment size threshold when WAL is disabled."
        );
    }

    /// Create an [`Ingestion`] as described in [`open_ingestion()`] for a local data folder in a
    /// [`TempDir`] that contains the table created by [`table::TABLE_SQL`].
    async fn create_ingestion_with_table() -> (TempDir, Ingestion) {
        let (temp_dir, ingestion) = create_ingestion().await;
        create_table(&ingestion, table::table_metadata()).await;

        (temp_dir, ingestion)
    }

    /// Create an [`Ingestion`] as described in [`open_ingestion()`] for an empty local data folder
    /// in a [`TempDir`].
    async fn create_ingestion() -> (TempDir, Ingestion) {
        let temp_dir = tempfile::tempdir().unwrap();
        let ingestion = open_ingestion(&temp_dir, true).await;

        (temp_dir, ingestion)
    }

    /// Open an [`Ingestion`] for the local data folder in `temp_dir`. If `with_write_ahead_log` is
    /// `true`, the write-ahead log is enabled. The reserved memory and the buffer size threshold
    /// are 64 MiB, so the data ingested by the tests is only flushed on request unless they are
    /// changed.
    async fn open_ingestion(temp_dir: &TempDir, with_write_ahead_log: bool) -> Ingestion {
        let local_data_folder = Arc::new(DataFolder::open_local(temp_dir.path()).await.unwrap());

        let maybe_write_ahead_log = if with_write_ahead_log {
            Some(
                WriteAheadLog::try_new(&local_data_folder, 64 * 1024 * 1024)
                    .await
                    .unwrap(),
            )
        } else {
            None
        };

        Ingestion::try_new(
            local_data_folder,
            Arc::new(TableStates::new()),
            maybe_write_ahead_log,
            64 * 1024 * 1024,
            64 * 1024 * 1024,
        )
        .await
        .unwrap()
    }

    /// Create the table with `table_metadata` in the local data folder of `ingestion` and in
    /// `ingestion`.
    async fn create_table(ingestion: &Ingestion, table_metadata: TableMetadata) {
        ingestion
            .local_data_folder
            .create_table(&table_metadata)
            .await
            .unwrap();

        ingestion
            .create_table(Arc::new(table_metadata))
            .await
            .unwrap();
    }

    /// Return the metadata of a table named [`SECOND_TABLE_NAME`] with the same columns as the
    /// table created by [`table::TABLE_SQL`].
    fn second_table_metadata() -> TableMetadata {
        let table_metadata = table::table_metadata();

        TableMetadata::try_new(
            SECOND_TABLE_NAME.to_owned(),
            table_metadata.query_schema,
            table_metadata.column_metadata,
        )
        .unwrap()
    }

    /// Ingest a batch with [`ROW_COUNT`] rows into the table created by [`table::TABLE_SQL`].
    async fn ingest_record_batch(ingestion: &Ingestion) {
        ingestion
            .ingest(TABLE_NAME, table::table_record_batch(ROW_COUNT))
            .await
            .unwrap();
    }

    /// Return the batch ingested by [`ingest_record_batch()`] with the error bounds of the table
    /// created by [`table::TABLE_SQL`] applied to it.
    fn bounded_record_batch() -> RecordBatch {
        modelardb_compression::apply_error_bounds(
            &table::table_metadata(),
            table::table_record_batch(ROW_COUNT),
        )
        .unwrap()
    }

    /// Return the data in the table with `table_name` in the local data folder of `ingestion` as
    /// one batch, or [`None`] if the table is empty.
    async fn read_record_batch(ingestion: &Ingestion, table_name: &str) -> Option<RecordBatch> {
        let (record_batches, _file_paths) = ingestion
            .local_data_folder
            .read_record_batches_and_file_paths(table_name)
            .await
            .unwrap();

        let first_record_batch = record_batches.first()?;
        Some(compute::concat_batches(&first_record_batch.schema(), &record_batches).unwrap())
    }

    /// Return the batches in the write-ahead log of `ingestion` that have not been persisted for
    /// the table created by [`table::TABLE_SQL`].
    async fn unpersisted_batches(ingestion: &Ingestion) -> Vec<(u64, RecordBatch)> {
        ingestion
            .maybe_write_ahead_log
            .as_ref()
            .unwrap()
            .read()
            .await
            .unpersisted_batches_in_table_log(TABLE_NAME)
            .unwrap()
    }
}
