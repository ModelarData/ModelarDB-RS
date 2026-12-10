/* Copyright 2022 The ModelarDB Contributors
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

//! Buffers the data ingested into each table in memory and flushes it to the local data folder as
//! Apache Parquet files in Delta Lake. If the write-ahead log is enabled, the data is logged before
//! it is buffered, so data that has not been flushed when the server terminates is replayed when it
//! is started again. The local data folder is maintained by a periodic task that compacts each
//! table and transfers its data to the remote data folder if one is given.

pub(super) mod data_sink;
mod data_storage_compactor;
mod data_transfer;
mod ingestion;
mod maintenance;
mod memory_pool;
mod table_state;

use std::sync::Arc;

use datafusion::arrow::record_batch::RecordBatch;
use modelardb_storage::data_folder::DataFolder;
use modelardb_storage::write_ahead_log::WriteAheadLog;
use modelardb_types::types::TableMetadata;

use crate::configuration::ConfigurationManager;
use crate::data_folders::DataFolders;
use crate::error::{Result, table_does_not_exist_error};
use crate::storage::ingestion::Ingestion;
use crate::storage::maintenance::Maintenance;
use crate::storage::table_state::TableStates;

/// Manages the data ingested into each table, both while it is buffered in memory and after it is
/// flushed to the local data folder. Data in memory is not read by queries, so ingested data can
/// only be queried once it has been flushed. [`Ingestion`] ingests and flushes the data, and
/// [`Maintenance`] compacts and transfers the data in the local data folder. The
/// [`StorageEngine`] coordinates them for the operations that need both, i.e., TRUNCATE, DROP,
/// and closing it.
pub struct StorageEngine {
    /// The data folder that ingested data is flushed to.
    local_data_folder: Arc<DataFolder>,
    /// The state of each table in the local data folder.
    table_states: Arc<TableStates>,
    /// Ingests data into the tables and flushes it to the local data folder.
    ingestion: Ingestion,
    /// Compacts the tables in the local data folder and transfers their data to the remote data
    /// folder if one is given.
    maintenance: Arc<Maintenance>,
}

impl StorageEngine {
    /// Return a [`StorageEngine`] for the tables in the local data folder in `data_folders` using
    /// the settings in `configuration_manager`. If `data_folders` has a remote data folder, data is
    /// transferred to it. The periodic maintenance is started before the [`StorageEngine`] is
    /// returned. If the write-ahead log could not be created or the metadata of the tables could
    /// not be read, return [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(crate) async fn try_new(
        data_folders: &DataFolders,
        configuration_manager: &ConfigurationManager,
    ) -> Result<Arc<Self>> {
        let local_data_folder = data_folders.local_data_folder.clone();
        let table_states = Arc::new(TableStates::new());

        let maybe_write_ahead_log = if configuration_manager.wal_enabled() {
            let write_ahead_log = WriteAheadLog::try_new(
                &local_data_folder,
                configuration_manager.segment_size_threshold_in_bytes(),
            )
            .await?;

            Some(write_ahead_log)
        } else {
            None
        };

        let ingestion = Ingestion::try_new(
            local_data_folder.clone(),
            table_states.clone(),
            maybe_write_ahead_log,
            configuration_manager.ingested_reserved_memory_in_bytes(),
            configuration_manager.buffer_size_threshold_in_bytes(),
        )
        .await?;

        let maintenance = Maintenance::new(
            local_data_folder.clone(),
            data_folders.maybe_remote_data_folder.clone(),
            table_states.clone(),
            configuration_manager.optimize_target_file_size_in_bytes(),
            configuration_manager.vacuum_retention_period_in_seconds(),
            configuration_manager.transfer_batch_size_in_bytes(),
        );

        Ok(Arc::new(Self {
            local_data_folder,
            table_states,
            ingestion,
            maintenance,
        }))
    }

    /// Add the table with `table_metadata` as described in [`Ingestion::create_table()`].
    pub(crate) async fn create_table(&self, table_metadata: Arc<TableMetadata>) -> Result<()> {
        self.ingestion.create_table(table_metadata).await
    }

    /// Ingest `record_batch` into the table with `table_name` as described in
    /// [`Ingestion::ingest()`].
    pub(crate) async fn ingest(&self, table_name: &str, record_batch: RecordBatch) -> Result<()> {
        self.ingestion.ingest(table_name, record_batch).await
    }

    /// Flush the buffers of all tables as described in [`Ingestion::flush()`].
    pub(crate) async fn flush(&self) -> Result<()> {
        self.ingestion.flush().await
    }

    /// Replay the write-ahead log as described in [`Ingestion::replay_write_ahead_log()`].
    pub(crate) async fn replay_write_ahead_log(&self) -> Result<()> {
        self.ingestion.replay_write_ahead_log().await
    }

    /// Optimize the table with `table_name` as described in [`Maintenance::optimize_table()`].
    pub(crate) async fn optimize_table(
        &self,
        table_name: &str,
        maybe_target_size_in_bytes: Option<u64>,
    ) -> Result<()> {
        self.maintenance
            .optimize_table(table_name, maybe_target_size_in_bytes)
            .await
    }

    /// Transfer the data of all tables as described in [`Maintenance::transfer()`].
    pub(crate) async fn transfer(&self) -> Result<()> {
        self.maintenance.transfer().await
    }

    /// Delete all data in the table with `table_name` from the buffer, the write-ahead log if it is
    /// enabled, and the local data folder. If the table does not exist or its data could not be
    /// deleted, return [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(crate) async fn truncate_table(&self, table_name: &str) -> Result<()> {
        let table_state = self.table_states.get(table_name)?;
        let _maintenance = table_state.maintenance.lock().await;
        let mut buffer = table_state.buffer.write().await;

        if table_state.is_dropped() {
            return Err(table_does_not_exist_error(table_name));
        }

        // The unflushed data is deleted first, so it cannot be flushed or replayed after the table
        // is truncated.
        self.ingestion
            .truncate_unflushed_data(table_name, &mut buffer)
            .await?;

        self.local_data_folder.truncate_table(table_name).await?;

        Ok(())
    }

    /// Drop the table with `table_name` by deleting its data from the buffer, its log from the
    /// write-ahead log if it is enabled, and the table from the local data folder. If the table
    /// does not exist or could not be dropped, return
    /// [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(crate) async fn drop_table(&self, table_name: &str) -> Result<()> {
        let table_state = self.table_states.get(table_name)?;
        let _maintenance = table_state.maintenance.lock().await;
        let mut buffer = table_state.buffer.write().await;

        if table_state.is_dropped() {
            return Err(table_does_not_exist_error(table_name));
        }

        // The table is marked as dropped first, so data waiting to be ingested into it and the
        // periodic maintenance skip it from now on.
        table_state.mark_as_dropped();

        self.ingestion
            .drop_unflushed_data(table_name, &mut buffer)
            .await?;

        self.local_data_folder.drop_table(table_name).await?;
        self.table_states.remove(table_name);

        Ok(())
    }

    /// Stop the periodic maintenance as described in [`Maintenance::stop()`], then stop ingesting
    /// data and flush the buffers as described in [`Ingestion::close()`]. If a buffer could not be
    /// flushed, return [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(crate) async fn close(&self) -> Result<()> {
        self.maintenance.stop().await;
        self.ingestion.close().await
    }

    /// Return the amount of memory currently used for storing ingested data in bytes.
    pub(crate) fn ingested_used_memory_in_bytes(&self) -> u64 {
        self.ingestion.ingested_used_memory_in_bytes()
    }

    /// Set the amount of memory for storing ingested data as described in
    /// [`Ingestion::set_ingested_reserved_memory_in_bytes()`].
    pub(crate) fn set_ingested_reserved_memory_in_bytes(&self, new_value: u64) {
        self.ingestion
            .set_ingested_reserved_memory_in_bytes(new_value);
    }

    /// Set the buffer size threshold as described in
    /// [`Ingestion::set_buffer_size_threshold_in_bytes()`].
    pub(crate) fn set_buffer_size_threshold_in_bytes(&self, new_value: u64) {
        self.ingestion.set_buffer_size_threshold_in_bytes(new_value);
    }

    /// Set the segment size threshold of the write-ahead log as described in
    /// [`Ingestion::set_segment_size_threshold_in_bytes()`].
    pub(crate) async fn set_segment_size_threshold_in_bytes(&self, new_value: u64) -> Result<()> {
        self.ingestion
            .set_segment_size_threshold_in_bytes(new_value)
            .await
    }

    /// Set the transfer batch size as described in
    /// [`Maintenance::set_transfer_batch_size_in_bytes()`].
    pub(crate) fn set_transfer_batch_size_in_bytes(&self, new_value: Option<u64>) -> Result<()> {
        self.maintenance.set_transfer_batch_size_in_bytes(new_value)
    }

    /// Set the optimize target file size as described in
    /// [`Maintenance::set_optimize_target_file_size_in_bytes()`].
    pub(crate) fn set_optimize_target_file_size_in_bytes(&self, new_value: u64) {
        self.maintenance
            .set_optimize_target_file_size_in_bytes(new_value);
    }

    /// Set the vacuum retention period as described in
    /// [`Maintenance::set_vacuum_retention_period_in_seconds()`].
    pub(crate) fn set_vacuum_retention_period_in_seconds(&self, new_value: u64) {
        self.maintenance
            .set_vacuum_retention_period_in_seconds(new_value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use clap::Parser;
    use datafusion::arrow::compute;
    use modelardb_test::table::{self, TABLE_NAME};
    use modelardb_types::types::{Node, ServerMode};
    use tempfile::TempDir;

    use crate::ServerArgs;
    use crate::cluster::ClusterMode;

    /// Number of rows in the batches ingested by [`ingest_record_batch()`].
    const ROW_COUNT: usize = 10;

    // Tests for truncate_table().
    #[tokio::test]
    async fn test_truncate_table() {
        let (_temp_dir, storage_engine) = create_storage_engine_with_table().await;

        // Data should be deleted both from the Delta Lake and from the buffer.
        ingest_record_batch(&storage_engine).await;
        storage_engine.flush().await.unwrap();
        ingest_record_batch(&storage_engine).await;

        storage_engine.truncate_table(TABLE_NAME).await.unwrap();
        storage_engine.flush().await.unwrap();

        assert!(read_record_batch(&storage_engine).await.is_none());
        assert_eq!(storage_engine.ingested_used_memory_in_bytes(), 0);
    }

    #[tokio::test]
    async fn test_truncate_missing_table() {
        let (_temp_dir, storage_engine) = create_storage_engine().await;

        let result = storage_engine.truncate_table(TABLE_NAME).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!("Invalid Argument Error: Table with name '{TABLE_NAME}' does not exist.")
        );
    }

    // Tests for drop_table().
    #[tokio::test]
    async fn test_drop_table() {
        let (_temp_dir, storage_engine) = create_storage_engine_with_table().await;
        let table_state = storage_engine.table_states.get(TABLE_NAME).unwrap();

        ingest_record_batch(&storage_engine).await;
        storage_engine.drop_table(TABLE_NAME).await.unwrap();

        assert!(table_state.is_dropped());
        assert!(!storage_engine.table_states.contains(TABLE_NAME));
        assert!(
            !storage_engine
                .local_data_folder
                .table_exists(TABLE_NAME)
                .await
                .unwrap()
        );
        assert_eq!(storage_engine.ingested_used_memory_in_bytes(), 0);
    }

    #[tokio::test]
    async fn test_drop_missing_table() {
        let (_temp_dir, storage_engine) = create_storage_engine().await;

        let result = storage_engine.drop_table(TABLE_NAME).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!("Invalid Argument Error: Table with name '{TABLE_NAME}' does not exist.")
        );
    }

    // Tests for close().
    #[tokio::test]
    async fn test_close() {
        let (_temp_dir, storage_engine) = create_storage_engine_with_table().await;

        ingest_record_batch(&storage_engine).await;
        storage_engine.close().await.unwrap();

        let bounded_record_batch = modelardb_compression::apply_error_bounds(
            &table::table_metadata(),
            table::table_record_batch(ROW_COUNT),
        )
        .unwrap();

        assert_eq!(
            read_record_batch(&storage_engine).await.unwrap(),
            bounded_record_batch
        );

        // Data ingested after the storage engine is closed is rejected, so it is never lost.
        let result = storage_engine
            .ingest(TABLE_NAME, table::table_record_batch(ROW_COUNT))
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid State Error: Data cannot be ingested since the storage engine is closed."
        );
    }

    /// Create a [`StorageEngine`] as described in [`create_storage_engine()`] and create the table
    /// created by [`table::TABLE_SQL`] in its local data folder and in the [`StorageEngine`].
    async fn create_storage_engine_with_table() -> (TempDir, Arc<StorageEngine>) {
        let (temp_dir, storage_engine) = create_storage_engine().await;
        let table_metadata = table::table_metadata();

        storage_engine
            .local_data_folder
            .create_table(&table_metadata)
            .await
            .unwrap();

        storage_engine
            .create_table(Arc::new(table_metadata))
            .await
            .unwrap();

        (temp_dir, storage_engine)
    }

    /// Create a [`StorageEngine`] with the default settings and a local data folder in a
    /// [`TempDir`].
    async fn create_storage_engine() -> (TempDir, Arc<StorageEngine>) {
        let temp_dir = tempfile::tempdir().unwrap();
        let local_data_folder = Arc::new(DataFolder::open_local(temp_dir.path()).await.unwrap());

        let data_folders =
            DataFolders::new(local_data_folder.clone(), None, local_data_folder.clone());

        let server_args = ServerArgs::parse_from(["modelardbd", "edge", "data"]);
        let node = Node::new("edge".to_owned(), ServerMode::Edge);
        let configuration_manager = ConfigurationManager::try_new(
            local_data_folder,
            ClusterMode::SingleNode(node),
            server_args,
        )
        .await
        .unwrap();

        let storage_engine = StorageEngine::try_new(&data_folders, &configuration_manager)
            .await
            .unwrap();

        (temp_dir, storage_engine)
    }

    /// Ingest a batch with [`ROW_COUNT`] rows into the table created by [`table::TABLE_SQL`].
    async fn ingest_record_batch(storage_engine: &StorageEngine) {
        storage_engine
            .ingest(TABLE_NAME, table::table_record_batch(ROW_COUNT))
            .await
            .unwrap();
    }

    /// Return the data in the table created by [`table::TABLE_SQL`] in the local data folder of
    /// `storage_engine` as one batch, or [`None`] if the table is empty.
    async fn read_record_batch(storage_engine: &StorageEngine) -> Option<RecordBatch> {
        let (record_batches, _file_paths) = storage_engine
            .local_data_folder
            .read_record_batches_and_file_paths(TABLE_NAME)
            .await
            .unwrap();

        let first_record_batch = record_batches.first()?;
        Some(compute::concat_batches(&first_record_batch.schema(), &record_batches).unwrap())
    }
}
