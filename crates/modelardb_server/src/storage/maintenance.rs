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

use std::sync::{Arc, Weak};
use std::time::Duration;

use modelardb_storage::data_folder::DataFolder;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::error;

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
    /// Create a new [`Maintenance`] for the tables in `table_states` in `local_data_folder` and
    /// start the periodic maintenance. The tables are compacted using
    /// `optimize_target_file_size_in_bytes` and `vacuum_retention_period_in_seconds`. If
    /// `maybe_remote_data_folder` is given, data is transferred to it using
    /// `maybe_transfer_batch_size_in_bytes`. The task that runs the periodic maintenance only holds
    /// a [`Weak`] reference to the [`Maintenance`], so it does not keep it alive.
    pub(super) fn new(
        local_data_folder: Arc<DataFolder>,
        maybe_remote_data_folder: Option<Arc<DataFolder>>,
        table_states: Arc<TableStates>,
        optimize_target_file_size_in_bytes: u64,
        vacuum_retention_period_in_seconds: u64,
        maybe_transfer_batch_size_in_bytes: Option<u64>,
    ) -> Arc<Self> {
        let data_storage_compactor = DataStorageCompactor::new(
            local_data_folder.clone(),
            optimize_target_file_size_in_bytes,
            vacuum_retention_period_in_seconds,
        );

        let maybe_data_transfer = maybe_remote_data_folder.map(|remote_data_folder| {
            DataTransfer::new(
                local_data_folder.clone(),
                remote_data_folder,
                maybe_transfer_batch_size_in_bytes,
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

    /// Stop the periodic maintenance and reject tables being optimized or transferred on request
    /// from then on. A table that is being maintained when this is called is finished first, so a
    /// transfer is never stopped between writing to the remote data folder and removing the files
    /// from the local data folder. If this is called again while the maintenance is stopping, the
    /// call also waits for it to stop.
    pub(super) async fn stop(&self) {
        self.cancellation_token.cancel();

        // The lock is held while waiting, so concurrent calls wait for the maintenance to stop
        // instead of returning while a table is still being maintained.
        let mut maybe_task = self.maybe_task.lock().await;

        if let Some(task) = maybe_task.take()
            && let Err(error) = task.await
        {
            error!("The periodic maintenance stopped due to: {error}");
        }

        // The maintenance lock of each table is taken once to wait for the tables that are being
        // optimized or transferred on request. They are not maintained after this, since the token
        // is checked after the lock is taken.
        for table_state in self.table_states.all() {
            let _maintenance = table_state.maintenance.lock().await;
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

        self.check_is_not_stopped()?;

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

            self.check_is_not_stopped()?;

            if !table_state.is_dropped() {
                data_transfer
                    .transfer_table(&table_state.table_metadata.name)
                    .await?;
            }
        }

        Ok(())
    }

    /// Return [`ModelarDbServerError`] if the maintenance has been stopped with
    /// [`Maintenance::stop()`], otherwise return [`Ok`].
    fn check_is_not_stopped(&self) -> Result<()> {
        if self.cancellation_token.is_cancelled() {
            Err(ModelarDbServerError::InvalidState(
                "Tables cannot be maintained since the storage engine is closed.".to_owned(),
            ))
        } else {
            Ok(())
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::arrow::compute;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};
    use modelardb_test::data_folder;
    use modelardb_test::table::{self, TABLE_NAME};
    use tempfile::TempDir;

    /// Number of rows in each file written by the tests.
    const ROW_COUNT: usize = 10;

    const MISSING_TABLE_NAME: &str = "missing_table";

    // Tests for stop().
    #[tokio::test]
    async fn test_stop() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;

        maintenance.stop().await;

        assert!(maintenance.cancellation_token.is_cancelled());
        assert!(maintenance.maybe_task.lock().await.is_none());
    }

    // Tests for optimize_table().
    #[tokio::test]
    async fn test_optimize_table() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;

        table::write_files(&maintenance.local_data_folder, 3, ROW_COUNT).await;
        assert_eq!(table::file_count(&maintenance.local_data_folder).await, 3);

        maintenance.optimize_table(TABLE_NAME, None).await.unwrap();

        assert_eq!(table::file_count(&maintenance.local_data_folder).await, 1);
    }

    #[tokio::test]
    async fn test_optimize_table_after_stop() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;
        table::write_files(&maintenance.local_data_folder, 3, ROW_COUNT).await;
        maintenance.stop().await;

        let result = maintenance.optimize_table(TABLE_NAME, None).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid State Error: Tables cannot be maintained since the storage engine is closed."
        );
        assert_eq!(table::file_count(&maintenance.local_data_folder).await, 3);
    }

    #[tokio::test]
    async fn test_optimize_missing_table() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;

        let result = maintenance.optimize_table(MISSING_TABLE_NAME, None).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist."
            )
        );
    }

    // Tests for transfer().
    #[tokio::test]
    async fn test_transfer() {
        let (temp_dirs, maintenance) = create_maintenance(true).await;

        table::write_files(&maintenance.local_data_folder, 1, ROW_COUNT).await;
        maintenance.transfer().await.unwrap();

        assert_transferred(&temp_dirs, &maintenance).await;
    }

    #[tokio::test]
    async fn test_transfer_after_stop() {
        let (_temp_dirs, maintenance) = create_maintenance(true).await;
        table::write_files(&maintenance.local_data_folder, 1, ROW_COUNT).await;
        maintenance.stop().await;

        let result = maintenance.transfer().await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid State Error: Tables cannot be maintained since the storage engine is closed."
        );
        assert_eq!(table::file_count(&maintenance.local_data_folder).await, 1);
    }

    #[tokio::test]
    async fn test_transfer_without_remote_data_folder() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;

        let result = maintenance.transfer().await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid State Error: Storage engine is not configured to transfer data."
        );
    }

    // Tests for maintain_tables().
    #[tokio::test]
    async fn test_maintain_tables_compacts_table() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;

        table::write_files(&maintenance.local_data_folder, 3, ROW_COUNT).await;
        set_optimize_target_file_size_to_table_size(&maintenance).await;

        maintenance.maintain_tables().await;

        assert_eq!(table::file_count(&maintenance.local_data_folder).await, 1);
    }

    #[tokio::test]
    async fn test_maintain_tables_checks_changed_table_for_compaction_again() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;
        let local_data_folder = &maintenance.local_data_folder;

        table::write_files(local_data_folder, 3, ROW_COUNT).await;

        // The files are the same size, so a target of four files is only reached by a fourth file.
        let file_sizes = table::file_sizes(local_data_folder).await;
        maintenance.set_optimize_target_file_size_in_bytes(file_sizes[0] * 4);

        maintenance.maintain_tables().await;
        assert_eq!(table::file_count(local_data_folder).await, 3);

        // The table is checked again with the same target once it has changed.
        table::write_files(local_data_folder, 1, ROW_COUNT).await;
        maintenance.maintain_tables().await;

        assert_eq!(table::file_count(local_data_folder).await, 1);
    }

    #[tokio::test]
    async fn test_maintain_tables_does_not_check_unchanged_table_for_compaction_again() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;

        table::write_files(&maintenance.local_data_folder, 3, ROW_COUNT).await;

        // The files are not compacted since they are smaller than the default target together.
        maintenance.maintain_tables().await;
        assert_eq!(table::file_count(&maintenance.local_data_folder).await, 3);

        // The table is not checked again with a target its files reach together, since it has not
        // changed since it was last checked.
        set_optimize_target_file_size_to_table_size(&maintenance).await;
        maintenance.maintain_tables().await;

        assert_eq!(table::file_count(&maintenance.local_data_folder).await, 3);
    }

    #[tokio::test]
    async fn test_maintain_tables_transfers_table() {
        let (temp_dirs, maintenance) = create_maintenance(true).await;
        maintenance
            .set_transfer_batch_size_in_bytes(Some(1))
            .unwrap();

        table::write_files(&maintenance.local_data_folder, 1, ROW_COUNT).await;
        maintenance.maintain_tables().await;

        assert_transferred(&temp_dirs, &maintenance).await;
    }

    #[tokio::test]
    async fn test_maintain_tables_transfers_table_that_cannot_be_compacted() {
        let (temp_dirs, maintenance) = create_maintenance(true).await;
        maintenance
            .set_transfer_batch_size_in_bytes(Some(1))
            .unwrap();

        table::write_files(&maintenance.local_data_folder, 1, ROW_COUNT).await;

        // Optimizing with a target of zero fails, so the table cannot be compacted.
        maintenance.set_optimize_target_file_size_in_bytes(0);
        maintenance.maintain_tables().await;

        assert_transferred(&temp_dirs, &maintenance).await;
    }

    #[tokio::test]
    async fn test_maintain_tables_stops_when_cancelled() {
        let (_temp_dirs, maintenance) = create_maintenance(true).await;
        maintenance
            .set_transfer_batch_size_in_bytes(Some(1))
            .unwrap();

        table::write_files(&maintenance.local_data_folder, 3, ROW_COUNT).await;
        set_optimize_target_file_size_to_table_size(&maintenance).await;

        maintenance.cancellation_token.cancel();
        maintenance.maintain_tables().await;

        // The table should not be compacted or transferred since the maintenance was cancelled.
        assert_eq!(table::file_count(&maintenance.local_data_folder).await, 3);
    }

    // Tests for set_transfer_batch_size_in_bytes().
    #[tokio::test]
    async fn test_set_transfer_batch_size_in_bytes_without_remote_data_folder() {
        let (_temp_dirs, maintenance) = create_maintenance(false).await;

        let result = maintenance.set_transfer_batch_size_in_bytes(Some(1));

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid State Error: Storage engine is not configured to transfer data."
        );
    }

    /// Create a [`Maintenance`] for a local data folder in the first [`TempDir`] that contains the
    /// table created by [`table::TABLE_SQL`]. If `with_remote_data_folder` is `true`, the second
    /// [`TempDir`] is used as the remote data folder and the table is also created in it. The
    /// optimize target file size is 64 MiB, so the files written by the tests are not compacted
    /// unless it is changed, and data is only transferred on request.
    async fn create_maintenance(with_remote_data_folder: bool) -> ([TempDir; 2], Arc<Maintenance>) {
        let temp_dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];

        let local_data_folder = Arc::new(
            data_folder::local_file_system_data_folder_with_table(temp_dirs[0].path()).await,
        );
        let maybe_remote_data_folder = if with_remote_data_folder {
            Some(Arc::new(
                data_folder::local_file_system_data_folder_with_table(temp_dirs[1].path()).await,
            ))
        } else {
            None
        };

        // The tests write data directly to the local data folder, so no memory is reserved.
        let memory_pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let memory_reservation = MemoryConsumer::new(TABLE_NAME).register(&memory_pool);

        let table_states = Arc::new(TableStates::new());
        table_states.insert(TableState::new(
            Arc::new(table::table_metadata()),
            memory_reservation,
        ));

        let maintenance = Maintenance::new(
            local_data_folder,
            maybe_remote_data_folder,
            table_states,
            64 * 1024 * 1024,
            7 * 24 * 60 * 60,
            None,
        );

        (temp_dirs, maintenance)
    }

    /// Set the optimize target file size of `maintenance` to the total size of the files in the
    /// table created by [`table::TABLE_SQL`], so the files are compactable together.
    async fn set_optimize_target_file_size_to_table_size(maintenance: &Maintenance) {
        let file_sizes = table::file_sizes(&maintenance.local_data_folder).await;
        maintenance.set_optimize_target_file_size_in_bytes(file_sizes.iter().sum());
    }

    /// Assert that the file written by the test has been transferred from the local data folder of
    /// `maintenance` to the remote data folder in the second [`TempDir`] in `temp_dirs`.
    async fn assert_transferred(temp_dirs: &[TempDir; 2], maintenance: &Maintenance) {
        let remote_data_folder = DataFolder::open_local(temp_dirs[1].path()).await.unwrap();

        assert!(
            read_record_batch(&maintenance.local_data_folder)
                .await
                .is_none()
        );
        assert_eq!(
            read_record_batch(&remote_data_folder).await.unwrap(),
            table::table_record_batch(ROW_COUNT)
        );
    }

    /// Return the data in the table created by [`table::TABLE_SQL`] in `data_folder` as one batch,
    /// or [`None`] if the table is empty.
    async fn read_record_batch(data_folder: &DataFolder) -> Option<RecordBatch> {
        let (record_batches, _file_paths) = data_folder
            .read_record_batches_and_file_paths(TABLE_NAME)
            .await
            .unwrap();

        let first_record_batch = record_batches.first()?;
        Some(compute::concat_batches(&first_record_batch.schema(), &record_batches).unwrap())
    }
}
