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
