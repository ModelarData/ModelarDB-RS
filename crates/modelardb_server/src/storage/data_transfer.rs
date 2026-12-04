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

//! Support for efficiently transferring data to a remote object store. Data saved locally on disk
//! is kept there until it is of a sufficient size to be transferred efficiently.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use modelardb_storage::data_folder::DataFolder;
use tracing::debug;

use crate::error::Result;

/// Transfers the data of each table in the local data folder to the remote data folder once the
/// files of the table reach the transfer batch size together. The transferred files are removed
/// from the local data folder, while files written during the transfer are kept.
pub(super) struct DataTransfer {
    /// The data folder containing all data managed by the
    /// [`StorageEngine`](crate::storage::StorageEngine).
    local_data_folder: Arc<DataFolder>,
    /// The data folder that the data should be transferred to.
    remote_data_folder: Arc<DataFolder>,
    /// The number of bytes that are required before transferring a batch of data to the remote
    /// Delta Lake. If [`None`], data is only transferred on an explicit flush.
    transfer_batch_size_in_bytes: Mutex<Option<u64>>,
}

impl DataTransfer {
    /// Create a new [`DataTransfer`] that transfers the data in `local_data_folder` to
    /// `remote_data_folder` once a table's files reach `transfer_batch_size_in_bytes` together.
    pub(super) fn new(
        local_data_folder: Arc<DataFolder>,
        remote_data_folder: Arc<DataFolder>,
        transfer_batch_size_in_bytes: Option<u64>,
    ) -> Self {
        Self {
            local_data_folder,
            remote_data_folder,
            transfer_batch_size_in_bytes: Mutex::new(transfer_batch_size_in_bytes),
        }
    }

    /// Transfer the data of the table with `table_name` if its files with the sizes in `file_sizes`
    /// reach `transfer_batch_size_in_bytes` together. Returns [`Ok`] if the table did not need to
    /// be transferred or was transferred successfully, otherwise
    /// [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(super) async fn transfer_table_if_needed(
        &self,
        table_name: &str,
        file_sizes: &[u64],
    ) -> Result<()> {
        let table_size_in_bytes: u64 = file_sizes.iter().sum();

        if self
            .transfer_batch_size_in_bytes()
            .is_some_and(|transfer_batch_size_in_bytes| {
                table_size_in_bytes >= transfer_batch_size_in_bytes
            })
        {
            self.transfer_table(table_name).await?;
        }

        Ok(())
    }

    /// Transfer the data stored locally for the table with `table_name` to the remote data folder.
    /// Once transferred, the files containing the data are removed from the local data folder.
    /// Data written to the table during the transfer is not removed. Returns [`Ok`] if the data was
    /// transferred successfully, otherwise [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    /// Note that if the files could not be removed after the data was written to the remote data
    /// folder, the data is transferred again by the next transfer.
    pub(super) async fn transfer_table(&self, table_name: &str) -> Result<()> {
        let (record_batches, file_paths) = self
            .local_data_folder
            .read_record_batches_and_file_paths(table_name)
            .await?;

        // An empty table is not transferred since there is no data to transfer.
        if file_paths.is_empty() {
            return Ok(());
        }

        debug!(
            "Transferring {} files for the table '{table_name}'.",
            file_paths.len()
        );

        self.remote_data_folder
            .write_record_batches(table_name, &record_batches, HashSet::new())
            .await?;

        self.local_data_folder
            .remove_files(table_name, &file_paths)
            .await?;

        debug!(
            "Transferred {} files to the remote table '{table_name}'.",
            file_paths.len()
        );

        Ok(())
    }

    /// Return the number of bytes that are required before transferring a batch of data to the
    /// remote Delta Lake. If [`None`], data is only transferred on an explicit flush.
    fn transfer_batch_size_in_bytes(&self) -> Option<u64> {
        *self
            .transfer_batch_size_in_bytes
            .lock()
            .expect("Mutex should not be poisoned.")
    }

    /// Set the number of bytes that are required before transferring a batch of data to the remote
    /// Delta Lake to `new_transfer_batch_size_in_bytes`. The new size takes effect the next time
    /// each table is checked for transfer.
    pub(super) fn set_transfer_batch_size_in_bytes(
        &self,
        new_transfer_batch_size_in_bytes: Option<u64>,
    ) {
        *self
            .transfer_batch_size_in_bytes
            .lock()
            .expect("Mutex should not be poisoned.") = new_transfer_batch_size_in_bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use modelardb_test::table::{self, NORMAL_TABLE_NAME, TIME_SERIES_TABLE_NAME};
    use tempfile::{self, TempDir};

    const EXPECTED_TIME_SERIES_TABLE_FILE_SIZE: u64 = 2349;

    // Tests for data transfer component.
    #[tokio::test]
    async fn test_include_existing_files_on_start_up() {
        let (_temp_dir, local_data_folder) = create_local_data_folder_with_tables().await;

        let (normal_table_files_size, time_series_table_files_size) =
            write_batches_to_tables(&local_data_folder, 1).await;
        let (_target_dir, data_transfer) = create_data_transfer_component(local_data_folder).await;

        assert_eq!(
            *data_transfer
                .table_size_in_bytes
                .get(NORMAL_TABLE_NAME)
                .unwrap(),
            normal_table_files_size
        );

        assert_eq!(
            *data_transfer
                .table_size_in_bytes
                .get(TIME_SERIES_TABLE_NAME)
                .unwrap(),
            time_series_table_files_size
        );
    }

    #[tokio::test]
    async fn test_add_batch_to_new_table() {
        let (_temp_dir, local_data_folder) = create_local_data_folder_with_tables().await;

        let (_target_dir, data_transfer) =
            create_data_transfer_component(local_data_folder.clone()).await;
        let (_normal_table_files_size, time_series_table_files_size) =
            write_batches_to_tables(&local_data_folder, 1).await;

        assert!(
            data_transfer
                .increase_table_size(TIME_SERIES_TABLE_NAME, time_series_table_files_size)
                .await
                .is_ok()
        );

        assert_eq!(
            *data_transfer
                .table_size_in_bytes
                .get(TIME_SERIES_TABLE_NAME)
                .unwrap(),
            EXPECTED_TIME_SERIES_TABLE_FILE_SIZE
        );
    }

    #[tokio::test]
    async fn test_add_batch_to_existing_table() {
        let (_temp_dir, local_data_folder) = create_local_data_folder_with_tables().await;

        let (_target_dir, data_transfer) =
            create_data_transfer_component(local_data_folder.clone()).await;
        let (_normal_table_files_size, time_series_table_files_size) =
            write_batches_to_tables(&local_data_folder, 1).await;

        data_transfer
            .increase_table_size(TIME_SERIES_TABLE_NAME, time_series_table_files_size)
            .await
            .unwrap();
        data_transfer
            .increase_table_size(TIME_SERIES_TABLE_NAME, time_series_table_files_size)
            .await
            .unwrap();

        assert_eq!(
            *data_transfer
                .table_size_in_bytes
                .get(TIME_SERIES_TABLE_NAME)
                .unwrap(),
            EXPECTED_TIME_SERIES_TABLE_FILE_SIZE * 2
        );
    }

    #[tokio::test]
    async fn test_mark_table_as_dropped() {
        let (_temp_dir, local_data_folder) = create_local_data_folder_with_tables().await;

        let (_target_dir, mut data_transfer) =
            create_data_transfer_component(local_data_folder.clone()).await;

        data_transfer.mark_table_as_dropped(TIME_SERIES_TABLE_NAME);
        assert!(
            data_transfer
                .dropped_tables
                .contains(TIME_SERIES_TABLE_NAME)
        );
    }

    #[tokio::test]
    async fn test_clear_table_size() {
        let (_temp_dir, local_data_folder) = create_local_data_folder_with_tables().await;

        let (_target_dir, mut data_transfer) =
            create_data_transfer_component(local_data_folder.clone()).await;
        let (_normal_table_files_size, time_series_table_files_size) =
            write_batches_to_tables(&local_data_folder, 1).await;

        data_transfer
            .increase_table_size(TIME_SERIES_TABLE_NAME, time_series_table_files_size)
            .await
            .unwrap();

        data_transfer.mark_table_as_dropped(TIME_SERIES_TABLE_NAME);

        assert_eq!(
            data_transfer.clear_table(TIME_SERIES_TABLE_NAME),
            EXPECTED_TIME_SERIES_TABLE_FILE_SIZE
        );

        // The table should be removed from the in-memory tracking of compressed files and removed
        // from the dropped tables.
        assert!(
            !data_transfer
                .table_size_in_bytes
                .contains_key(TIME_SERIES_TABLE_NAME)
        );

        assert!(data_transfer.dropped_tables.is_empty());
    }

    #[tokio::test]
    async fn test_increase_transfer_batch_size_in_bytes() {
        let (_temp_dir, local_data_folder) = create_local_data_folder_with_tables().await;

        write_batches_to_tables(&local_data_folder, 2).await;
        let (_, mut data_transfer) = create_data_transfer_component(local_data_folder).await;

        data_transfer
            .set_transfer_batch_size_in_bytes(Some(EXPECTED_TIME_SERIES_TABLE_FILE_SIZE * 10))
            .await
            .unwrap();

        assert_eq!(
            data_transfer.transfer_batch_size_in_bytes,
            Some(EXPECTED_TIME_SERIES_TABLE_FILE_SIZE * 10)
        );

        // Data should not have been transferred.
        assert_eq!(
            *data_transfer
                .table_size_in_bytes
                .get(TIME_SERIES_TABLE_NAME)
                .unwrap(),
            EXPECTED_TIME_SERIES_TABLE_FILE_SIZE * 2
        );
    }

    #[tokio::test]
    async fn test_set_transfer_batch_size_in_bytes_to_none() {
        let (_temp_dir, local_data_folder) = create_local_data_folder_with_tables().await;

        write_batches_to_tables(&local_data_folder, 2).await;
        let (_, mut data_transfer) = create_data_transfer_component(local_data_folder).await;

        assert_eq!(
            data_transfer.transfer_batch_size_in_bytes,
            Some(EXPECTED_TIME_SERIES_TABLE_FILE_SIZE * 3 - 1)
        );

        data_transfer
            .set_transfer_batch_size_in_bytes(None)
            .await
            .unwrap();

        assert_eq!(data_transfer.transfer_batch_size_in_bytes, None);

        // Data should not have been transferred.
        assert_eq!(
            *data_transfer
                .table_size_in_bytes
                .get(TIME_SERIES_TABLE_NAME)
                .unwrap(),
            EXPECTED_TIME_SERIES_TABLE_FILE_SIZE * 2
        );
    }

    /// Create a [`DataFolder`] in a local [`TempDir`] and create a single normal table and a
    /// single time series table in it.
    async fn create_local_data_folder_with_tables() -> (TempDir, Arc<DataFolder>) {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_dir_url = temp_dir.path().to_str().unwrap();
        let local_data_folder = Arc::new(DataFolder::open_local_url(temp_dir_url).await.unwrap());

        // Create a normal table.
        local_data_folder
            .create_normal_table(NORMAL_TABLE_NAME, &table::normal_table_schema())
            .await
            .unwrap();

        // Create a time series table.
        let time_series_table_metadata = table::time_series_table_metadata();
        local_data_folder
            .create_time_series_table(&time_series_table_metadata)
            .await
            .unwrap();

        (temp_dir, local_data_folder)
    }

    /// Write `batch_write_count` batches to the normal table and the time series table in the local
    /// data folder and return the total size of the files in each table.
    async fn write_batches_to_tables(
        local_data_folder: &DataFolder,
        batch_write_count: u8,
    ) -> (u64, u64) {
        for _ in 0..batch_write_count {
            // Write to the normal table.
            local_data_folder
                .write_record_batches(NORMAL_TABLE_NAME, vec![table::normal_table_record_batch()])
                .await
                .unwrap();

            // Write to the time series table.
            local_data_folder
                .write_record_batches(
                    TIME_SERIES_TABLE_NAME,
                    vec![table::compressed_segments_record_batch()],
                )
                .await
                .unwrap();
        }

        (
            table_files_size(local_data_folder, NORMAL_TABLE_NAME).await,
            table_files_size(local_data_folder, TIME_SERIES_TABLE_NAME).await,
        )
    }

    /// Return the total size of the files in the table with `table_name` in `local_data_folder`.
    async fn table_files_size(local_data_folder: &DataFolder, table_name: &str) -> u64 {
        local_data_folder
            .table_file_sizes(table_name)
            .await
            .unwrap()
            .into_iter()
            .sum()
    }

    /// Create a data transfer component with a target object store that is deleted once the test is finished.
    async fn create_data_transfer_component(
        local_data_folder: Arc<DataFolder>,
    ) -> (TempDir, DataTransfer) {
        let target_dir = tempfile::tempdir().unwrap();
        let target_dir_url = target_dir.path().to_str().unwrap();
        let remote_data_folder =
            Arc::new(DataFolder::open_local_url(target_dir_url).await.unwrap());

        // Set the transfer batch size so that data is transferred if three batches are written.
        let data_transfer = DataTransfer::try_new(
            local_data_folder,
            remote_data_folder,
            Some(EXPECTED_TIME_SERIES_TABLE_FILE_SIZE * 3 - 1),
        )
        .await
        .unwrap();

        (target_dir, data_transfer)
    }
}
