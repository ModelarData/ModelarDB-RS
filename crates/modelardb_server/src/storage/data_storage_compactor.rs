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

//! Support for automatically compacting the data stored on disk. As ingested data is flushed, many
//! small Apache Parquet files accumulate for each table. This component compacts a table by merging
//! those small files into fewer larger ones and vacuuming the files left behind, reducing storage
//! use and query time.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use modelardb_storage::data_folder::DataFolder;
use tracing::debug;

use crate::error::Result;

/// Compacts each table by merging the many small Apache Parquet files that accumulate for it into
/// fewer larger files and vacuuming the files left behind. A table is compacted once its files that
/// are smaller than the target size reach the target size together. The component only operates on
/// the local data folder.
pub(super) struct DataStorageCompactor {
    /// The data folder containing all data managed by the
    /// [`StorageEngine`](crate::storage::StorageEngine).
    local_data_folder: Arc<DataFolder>,
    /// The target size, in bytes, of the files produced when a table is optimized. A table is
    /// compacted once its files that are smaller than this size reach it together, so the same
    /// value decides both when to compact and how large the optimized files are.
    optimize_target_file_size_in_bytes: AtomicU64,
    /// The retention period, in seconds, used when a table is vacuumed as part of compaction.
    /// Note that a very low value can let the vacuum physically delete files that an in-progress
    /// query is still scanning, causing that query to fail.
    vacuum_retention_period_in_seconds: AtomicU64,
}

impl DataStorageCompactor {
    /// Create a new [`DataStorageCompactor`] that compacts the tables in `local_data_folder`,
    /// producing files of approximately `optimize_target_file_size_in_bytes` bytes and vacuuming
    /// with a retention period of `vacuum_retention_period_in_seconds` seconds.
    pub(super) fn new(
        local_data_folder: Arc<DataFolder>,
        optimize_target_file_size_in_bytes: u64,
        vacuum_retention_period_in_seconds: u64,
    ) -> Self {
        Self {
            local_data_folder,
            optimize_target_file_size_in_bytes: AtomicU64::new(optimize_target_file_size_in_bytes),
            vacuum_retention_period_in_seconds: AtomicU64::new(vacuum_retention_period_in_seconds),
        }
    }

    /// Compact the table with `table_name` if its files with the sizes in `file_sizes` that are
    /// smaller than `optimize_target_file_size_in_bytes` reach it together. The target is given by
    /// the caller, so the caller knows which target the table was checked with. Returns [`Ok`] if
    /// the table did not need compacting or was compacted successfully, otherwise
    /// [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    pub(super) async fn compact_table_if_needed(
        &self,
        table_name: &str,
        file_sizes: &[u64],
        optimize_target_file_size_in_bytes: u64,
    ) -> Result<()> {
        let compactable_size_in_bytes: u64 = file_sizes
            .iter()
            .filter(|size_in_bytes| **size_in_bytes < optimize_target_file_size_in_bytes)
            .sum();

        if compactable_size_in_bytes >= optimize_target_file_size_in_bytes {
            self.compact_table(table_name, optimize_target_file_size_in_bytes)
                .await?;
        }

        Ok(())
    }

    /// Compact the table with `table_name` by merging its small files into files of approximately
    /// `optimize_target_file_size_in_bytes` bytes and vacuuming the files left behind. Note that the
    /// vacuum can physically delete files that an in-progress query is still scanning if
    /// `vacuum_retention_period_in_seconds` is very low. Returns [`Ok`] if the table was compacted
    /// successfully, otherwise [`ModelarDbServerError`](crate::error::ModelarDbServerError).
    async fn compact_table(
        &self,
        table_name: &str,
        optimize_target_file_size_in_bytes: u64,
    ) -> Result<()> {
        debug!("Compacting the storage of the table '{table_name}'.");

        self.local_data_folder
            .optimize_table(table_name, Some(optimize_target_file_size_in_bytes))
            .await?;

        self.local_data_folder
            .vacuum_table(table_name, Some(self.vacuum_retention_period_in_seconds()))
            .await?;

        Ok(())
    }

    /// Return the target size, in bytes, of the files produced when a table is optimized.
    pub(super) fn optimize_target_file_size_in_bytes(&self) -> u64 {
        self.optimize_target_file_size_in_bytes
            .load(Ordering::Relaxed)
    }

    /// Set the target size, in bytes, of the files produced when a table is optimized to
    /// `new_optimize_target_file_size_in_bytes`.
    pub(super) fn set_optimize_target_file_size_in_bytes(
        &self,
        new_optimize_target_file_size_in_bytes: u64,
    ) {
        self.optimize_target_file_size_in_bytes
            .store(new_optimize_target_file_size_in_bytes, Ordering::Relaxed);
    }

    /// Return the retention period, in seconds, used when a table is vacuumed as part of
    /// compaction.
    fn vacuum_retention_period_in_seconds(&self) -> u64 {
        self.vacuum_retention_period_in_seconds
            .load(Ordering::Relaxed)
    }

    /// Set the retention period, in seconds, used when a table is vacuumed as part of compaction to
    /// `new_vacuum_retention_period_in_seconds`.
    pub(super) fn set_vacuum_retention_period_in_seconds(
        &self,
        new_vacuum_retention_period_in_seconds: u64,
    ) {
        self.vacuum_retention_period_in_seconds
            .store(new_vacuum_retention_period_in_seconds, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashSet;

    use modelardb_test::table::{self, TABLE_NAME, files_in_table_folder};
    use tempfile::TempDir;

    const OPTIMIZE_TARGET_FILE_SIZE_IN_BYTES: u64 = 1024 * 1024;
    const VACUUM_RETENTION_PERIOD_IN_SECONDS: u64 = 0;
    const BATCH_COUNT: usize = 3;

    // Tests for compact_table_if_needed().
    #[tokio::test]
    async fn test_compact_table_when_small_files_reach_target() {
        let (temp_dir, compactor) = create_data_storage_compactor_with_files().await;

        // A target that is equal to the total size of the files makes them compactable together.
        let initial_file_sizes = file_sizes(&compactor.local_data_folder).await;
        compactor
            .compact_table_if_needed(
                TABLE_NAME,
                &initial_file_sizes,
                initial_file_sizes.iter().sum(),
            )
            .await
            .unwrap();

        // The small files should be merged into a single file and the merged files vacuumed.
        assert_eq!(file_sizes(&compactor.local_data_folder).await.len(), 1);
        assert_eq!(files_in_table_folder(&temp_dir).len(), 2);
    }

    #[tokio::test]
    async fn test_do_not_compact_table_when_small_files_are_below_target() {
        let (temp_dir, compactor) = create_data_storage_compactor_with_files().await;

        let file_sizes = file_sizes(&compactor.local_data_folder).await;
        compactor
            .compact_table_if_needed(TABLE_NAME, &file_sizes, OPTIMIZE_TARGET_FILE_SIZE_IN_BYTES)
            .await
            .unwrap();

        // No files should be merged since the small files do not reach the target together.
        assert_eq!(files_in_table_folder(&temp_dir).len(), BATCH_COUNT + 1);
    }

    #[tokio::test]
    async fn test_do_not_compact_table_when_files_are_at_or_above_target() {
        let (temp_dir, compactor) = create_data_storage_compactor_with_files().await;

        // With a one-byte target, every file is already at or above the target, so none of them
        // are compactable.
        let file_sizes = file_sizes(&compactor.local_data_folder).await;
        compactor
            .compact_table_if_needed(TABLE_NAME, &file_sizes, 1)
            .await
            .unwrap();

        assert_eq!(files_in_table_folder(&temp_dir).len(), BATCH_COUNT + 1);
    }

    #[tokio::test]
    async fn test_do_not_compact_table_when_estimate_below_target() {
        let (_temp_dir, local_data_folder) = create_local_data_folder_with_table().await;
        let compactor = create_data_storage_compactor(local_data_folder.clone()).await;

        write_batches_to_table(&local_data_folder, BATCH_COUNT).await;

        let initial_file_count = table_file_count(&local_data_folder);
        assert_eq!(initial_file_count, BATCH_COUNT);

        compactor
            .increase_estimated_compactable_size(
                TIME_SERIES_TABLE_NAME,
                OPTIMIZE_TARGET_FILE_SIZE_IN_BYTES - 1,
            )
            .await
            .unwrap();

        // No files should have been compacted since the estimate did not reach the target.
        assert_eq!(table_file_count(&local_data_folder), initial_file_count);

        // The estimate should have accumulated without being reset.
        assert_eq!(
            *compactor
                .estimated_compactable_size_in_bytes
                .get(TIME_SERIES_TABLE_NAME)
                .unwrap(),
            OPTIMIZE_TARGET_FILE_SIZE_IN_BYTES - 1
        );
    }

    /// Create a [`DataStorageCompactor`] for a [`DataFolder`] in a local [`TempDir`] containing the
    /// table created by [`table::TABLE_SQL`] with [`BATCH_COUNT`] small files.
    async fn create_data_storage_compactor_with_files() -> (TempDir, DataStorageCompactor) {
        let temp_dir = tempfile::tempdir().unwrap();
        let local_data_folder = Arc::new(DataFolder::open_local(temp_dir.path()).await.unwrap());

        local_data_folder
            .create_table(&table::table_metadata())
            .await
            .unwrap();

        for _ in 0..BATCH_COUNT {
            local_data_folder
                .write_record_batches(TABLE_NAME, &[table::table_record_batch(10)], HashSet::new())
                .await
                .unwrap();
        }

        let compactor = DataStorageCompactor::new(
            local_data_folder,
            OPTIMIZE_TARGET_FILE_SIZE_IN_BYTES,
            VACUUM_RETENTION_PERIOD_IN_SECONDS,
        );

        (temp_dir, compactor)
    }

    /// Return the size of each file in the table in `local_data_folder`.
    async fn file_sizes(local_data_folder: &DataFolder) -> Vec<u64> {
        let (_version, file_sizes) = local_data_folder
            .table_version_and_file_sizes(TABLE_NAME)
            .await
            .unwrap();

        file_sizes
    }
}
