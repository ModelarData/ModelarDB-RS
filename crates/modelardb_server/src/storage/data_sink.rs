/* Copyright 2024 The ModelarDB Contributors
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

//! Implementation of a [`DataSink`] that writes [`RecordBatches`](RecordBatch) to
//! [`StorageEngine`].

use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::arrow::datatypes::Schema;
use datafusion::datasource::sink::DataSink;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, SendableRecordBatchStream};
use futures::StreamExt;
use modelardb_types::types::TableMetadata;

use crate::storage::StorageEngine;

/// [`DataSink`] that writes [`RecordBatches`](RecordBatch) inserted into a table to
/// [`StorageEngine`]. Assumes the generated columns are included, thus they are dropped without
/// checking the schema.
pub struct TableDataSink {
    /// Metadata for the table inserted data will be written to.
    table_metadata: Arc<TableMetadata>,
    /// Manages all data ingested into the system.
    storage_engine: Arc<StorageEngine>,
}

impl TableDataSink {
    pub fn new(table_metadata: Arc<TableMetadata>, storage_engine: Arc<StorageEngine>) -> Self {
        Self {
            table_metadata,
            storage_engine,
        }
    }
}

#[async_trait]
impl DataSink for TableDataSink {
    /// Return a snapshot of the set of metrics being collected by the [`DataSink`].
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    /// Return the [`DataSink's`](DataSink) schema. It is the query schema of the table, since
    /// Apache DataFusion passes all columns to [`DataSink::write_all()`], including the generated
    /// columns, and checks the data against this schema before it is written.
    fn schema(&self) -> &Arc<Schema> {
        &self.table_metadata.query_schema
    }

    /// Write all rows in `data` to [`StorageEngine`]. Returns the number of rows that have been
    /// written or a [`DataFusionError`] if the rows could not be inserted.
    async fn write_all(
        &self,
        mut data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> DataFusionResult<u64> {
        let mut rows_inserted: u64 = 0;

        while let Some(record_batch) = data.next().await {
            // Remove the generated columns from the record batch. The generated columns must be
            // part of the inserted data since Apache DataFusion checks it before passing it to
            // write_all().
            let record_batch =
                record_batch?.project(&self.table_metadata.query_schema_to_stored_schema)?;

            // Create a new record batch with the stored schema of the table to fix the problem
            // where the schema of the inserted data has different nullability.
            let record_batch = RecordBatch::try_new(
                self.table_metadata.stored_schema.clone(),
                record_batch.columns().to_vec(),
            )?;

            rows_inserted += record_batch.num_rows() as u64;

            self.storage_engine
                .ingest(&self.table_metadata.name, record_batch)
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
        }

        Ok(rows_inserted)
    }
}

impl Debug for TableDataSink {
    /// Write a string-based representation of the [`DataSink`] to `f`. Returns `Err` if
    /// `std::write` cannot format the string and write it to `f`.
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        let name = &self.table_metadata.name;
        write!(f, "TableDataSink for {name}")
    }
}

impl DisplayAs for TableDataSink {
    /// Write a string-based representation of the [`DataSink`] to `f`. Returns `Err` if
    /// `std::write` cannot format the string and write it to `f`.
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter<'_>) -> FmtResult {
        let name = &self.table_metadata.name;
        write!(f, "TableDataSink for {name}")
    }
}
