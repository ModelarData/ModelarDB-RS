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

//! Implementation of [`Maintenance`], which compacts the tables in the local data folder and
//! transfers their data to the remote data folder if one is given. A task does this periodically
//! until the maintenance is stopped.

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use modelardb_storage::data_folder::DataFolder;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::error;

use crate::configuration::ConfigurationManager;
use crate::data_folders::DataFolders;
use crate::error::{ModelarDbServerError, Result, table_does_not_exist_error};
use crate::storage::data_storage_compactor::DataStorageCompactor;
use crate::storage::data_transfer::DataTransfer;
use crate::storage::table_state::{TableState, TableStates};

/// How often the periodic maintenance checks the tables in the local data folder.
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(10);

/// Maintains the tables in the local data folder by compacting them and transferring their data to
/// the remote data folder if one is given. The tables are maintained periodically by a task, and
/// they can also be optimized and transferred on request. Only the maintenance lock of each table
/// is taken, so the data ingested into the tables is never accessed.
pub(super) struct Maintenance {
    /// The data folder containing the tables that are maintained.
    local_data_folder: Arc<DataFolder>,
    /// The state of each table in the local data folder.
    table_states: Arc<TableStates>,
    /// Compacts the tables in the local data folder.
    data_storage_compactor: DataStorageCompactor,
    /// Transfers the data in the local data folder to the remote data folder, if one is given.
    maybe_data_transfer: Option<DataTransfer>,
    /// Token that stops the periodic maintenance when it is cancelled.
    cancellation_token: CancellationToken,
    /// The task that runs the periodic maintenance, until [`Maintenance::stop()`] is called.
    maybe_task: Mutex<Option<JoinHandle<()>>>,
}

impl Maintenance {
    /// Create a new [`Maintenance`] for the tables in `table_states` in the local data folder in
    /// `data_folders` using the settings in `configuration_manager`, and start the periodic
    /// maintenance. If `data_folders` has a remote data folder, data is transferred to it. The task
    /// that runs the periodic maintenance only holds a [`Weak`] reference to the [`Maintenance`],
    /// so it does not keep it alive.
    pub(super) fn new(
        data_folders: &DataFolders,
        table_states: Arc<TableStates>,
        configuration_manager: &ConfigurationManager,
    ) -> Arc<Self> {
        let local_data_folder = data_folders.local_data_folder.clone();

        let data_storage_compactor = DataStorageCompactor::new(
            local_data_folder.clone(),
            configuration_manager.optimize_target_file_size_in_bytes(),
            configuration_manager.vacuum_retention_period_in_seconds(),
        );

        let maybe_data_transfer =
            data_folders
                .maybe_remote_data_folder
                .as_ref()
                .map(|remote_data_folder| {
                    DataTransfer::new(
                        local_data_folder.clone(),
                        remote_data_folder.clone(),
                        configuration_manager.transfer_batch_size_in_bytes(),
                    )
                });

        let cancellation_token = CancellationToken::new();

        Arc::new_cyclic(|weak_maintenance| {
            let task = tokio::spawn(maintain_tables_periodically(
                weak_maintenance.clone(),
                cancellation_token.clone(),
            ));

            Self {
                local_data_folder,
                table_states,
                data_storage_compactor,
                maybe_data_transfer,
                cancellation_token,
                maybe_task: Mutex::new(Some(task)),
            }
        })
    }

    /// Stop the periodic maintenance. A table that is being maintained when this is called is
    /// finished first, so a transfer is never stopped between writing to the remote data folder and
    /// removing the files from the local data folder.
    pub(super) async fn stop(&self) {
        self.cancellation_token.cancel();

        let maybe_task = self
            .maybe_task
            .lock()
            .expect("Mutex should not be poisoned.")
            .take();

        if let Some(task) = maybe_task
            && let Err(error) = task.await
        {
            error!("The periodic maintenance stopped due to: {error}");
        }
    }

    /// Optimize the table with `table_name` in the local data folder by merging its small files
    /// into fewer larger files of approximately `maybe_target_size_in_bytes` bytes. If a target
    /// size is not given, a default target size of 64 MiB is used. If the target size is zero, the
    /// table does not exist, or it could not be optimized, return [`ModelarDbServerError`].
    pub(super) async fn optimize_table(
        &self,
        table_name: &str,
        maybe_target_size_in_bytes: Option<u64>,
    ) -> Result<()> {
        let table_state = self.table_states.get(table_name)?;
        let _maintenance = table_state.maintenance.lock().await;

        if table_state.is_dropped() {
            return Err(table_does_not_exist_error(table_name));
        }

        self.local_data_folder
            .optimize_table(table_name, maybe_target_size_in_bytes)
            .await?;

        Ok(())
    }

    /// Transfer the data of all tables in the local data folder to the remote data folder. Data in
    /// memory is not flushed first. If no remote data folder is given or the data could not be
    /// transferred, return [`ModelarDbServerError`].
    pub(super) async fn transfer(&self) -> Result<()> {
        let data_transfer = self.data_transfer()?;

        for table_state in self.table_states.all() {
            let _maintenance = table_state.maintenance.lock().await;

            if !table_state.is_dropped() {
                data_transfer
                    .transfer_table(&table_state.table_metadata.name)
                    .await?;
            }
        }

        Ok(())
    }

    /// Check each table in the local data folder for compaction and transfer as described in
    /// [`Maintenance::maintain_table()`], until the periodic maintenance is stopped. Errors are
    /// logged, and the table is maintained again the next time this is called.
    async fn maintain_tables(&self) {
        for table_state in self.table_states.all() {
            if self.cancellation_token.is_cancelled() {
                return;
            }

            if let Err(error) = self.maintain_table(&table_state).await {
                error!(
                    "Failed to maintain the table '{}' due to: {error}",
                    table_state.table_metadata.name
                );
            }
        }
    }

    /// Compact the table with `table_state` if its small files reach the optimize target size
    /// together, and transfer its data to the remote data folder if its files reach the transfer
    /// batch size together. The maintenance lock of the table is held while it is maintained. If
    /// the table could not be compacted, the error is logged and the table is still transferred.
    /// If the files of the table could not be read or the table could not be transferred, return
    /// [`ModelarDbServerError`].
    async fn maintain_table(&self, table_state: &TableState) -> Result<()> {
        let mut last_compaction_check_version = table_state.maintenance.lock().await;

        if table_state.is_dropped() {
            return Ok(());
        }

        let table_name = &table_state.table_metadata.name;
        let (version, file_sizes) = self
            .local_data_folder
            .table_version_and_file_sizes(table_name)
            .await?;

        // A table is only checked for compaction if it has changed, since compacting can leave
        // small files that cannot be merged further, and they would otherwise be compacted every
        // time.
        if version != *last_compaction_check_version {
            // The error is only logged, so a table that cannot be compacted is still transferred.
            // The table is checked for compaction again the next time it is maintained.
            match self
                .data_storage_compactor
                .compact_table_if_needed(table_name, &file_sizes)
                .await
            {
                Ok(()) => *last_compaction_check_version = version,
                Err(error) => error!("Failed to compact the table '{table_name}' due to: {error}"),
            }
        }

        if let Some(data_transfer) = &self.maybe_data_transfer {
            data_transfer
                .transfer_table_if_needed(table_name, &file_sizes)
                .await?;
        }

        Ok(())
    }

    /// Return the [`DataTransfer`] if a remote data folder is given, otherwise return
    /// [`ModelarDbServerError`].
    fn data_transfer(&self) -> Result<&DataTransfer> {
        self.maybe_data_transfer.as_ref().ok_or_else(|| {
            ModelarDbServerError::InvalidState(
                "Storage engine is not configured to transfer data.".to_owned(),
            )
        })
    }

    /// Set the transfer batch size to `new_value`. The new value takes effect the next time the
    /// periodic maintenance checks each table. If no remote data folder is given, return
    /// [`ModelarDbServerError`].
    pub(super) fn set_transfer_batch_size_in_bytes(&self, new_value: Option<u64>) -> Result<()> {
        self.data_transfer()?
            .set_transfer_batch_size_in_bytes(new_value);

        Ok(())
    }

    /// Set the target file size used when automatically compacting a table to `new_value`. The new
    /// value is used for a table the next time it is checked for compaction, which is once its
    /// version has changed.
    pub(super) fn set_optimize_target_file_size_in_bytes(&self, new_value: u64) {
        self.data_storage_compactor
            .set_optimize_target_file_size_in_bytes(new_value);
    }

    /// Set the retention period used when automatically vacuuming a table during compaction to
    /// `new_value`. The new value is used the next time a table is compacted.
    pub(super) fn set_vacuum_retention_period_in_seconds(&self, new_value: u64) {
        self.data_storage_compactor
            .set_vacuum_retention_period_in_seconds(new_value);
    }
}

/// Maintain the tables of `maintenance` every [`MAINTENANCE_INTERVAL`] until `cancellation_token`
/// is cancelled or `maintenance` is dropped. A table that is being maintained when
/// `cancellation_token` is cancelled is finished first.
async fn maintain_tables_periodically(
    maintenance: Weak<Maintenance>,
    cancellation_token: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = cancellation_token.cancelled() => return,
            _ = tokio::time::sleep(MAINTENANCE_INTERVAL) => {}
        }

        let Some(maintenance) = maintenance.upgrade() else {
            return;
        };

        maintenance.maintain_tables().await;
    }
}
