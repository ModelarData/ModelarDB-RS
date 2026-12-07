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
    /// Return [`StorageEngine`] that writes ingested data to `local_data_folder` and optionally
    /// transfers compressed data to `remote_data_folder` if it is given. Returns
    /// [`ModelarDbServerError`] if `remote_data_folder` is given but [`DataTransfer`] cannot not be
    /// created.
    pub(super) async fn try_new(
        data_folders: DataFolders,
        wal_mode: WalMode,
        configuration_manager: &Arc<RwLock<ConfigurationManager>>,
    ) -> Result<Self> {
        // Create a shared memory pool.
        let configuration_manager = configuration_manager.read().await;
        let memory_pool = Arc::new(MemoryPool::new(
            configuration_manager.ingested_reserved_memory_in_bytes(),
        ));

        // Create threads and shared channels.
        let channels = Arc::new(Channels::new());

        // Create the uncompressed data manager.
        let uncompressed_data_manager = Arc::new(
            UncompressedDataManager::try_new(
                data_folders.local_data_folder.clone(),
                memory_pool.clone(),
                channels.clone(),
            )
            .await?,
        );

        // Create the compressed data manager.
        let data_storage_compactor = DataStorageCompactor::try_new(
            data_folders.local_data_folder.clone(),
            configuration_manager.optimize_target_file_size_in_bytes(),
            configuration_manager.vacuum_retention_period_in_seconds(),
        )
        .await?;

        let data_transfer = if let Some(remote_data_folder) = data_folders.maybe_remote_data_folder
        {
            let data_transfer = DataTransfer::try_new(
                data_folders.local_data_folder.clone(),
                remote_data_folder,
                configuration_manager.transfer_batch_size_in_bytes(),
            )
            .await?;

            Some(data_transfer)
        } else {
            None
        };

        let compressed_data_manager = Arc::new(CompressedDataManager::new(
            Arc::new(RwLock::new(data_storage_compactor)),
            Arc::new(RwLock::new(data_transfer)),
            data_folders.local_data_folder,
            channels.clone(),
            memory_pool.clone(),
            wal_mode.clone(),
        ));

        Ok(Self {
            uncompressed_data_manager,
            compressed_data_manager,
            memory_pool,
            channels,
            wal_mode,
        })
    }
}
