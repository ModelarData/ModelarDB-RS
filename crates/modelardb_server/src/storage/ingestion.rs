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
use std::sync::atomic::{AtomicU64, Ordering};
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
}
