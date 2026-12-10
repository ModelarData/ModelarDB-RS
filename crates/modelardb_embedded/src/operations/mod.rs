/* Copyright 2025 The ModelarDB Contributors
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

//! Operations for interacting with ModelarDB Apache Arrow Flight servers and data folders.

pub mod client;
pub mod data_folder;

use std::any::Any;
use std::collections::HashMap;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::common::DFSchema;
use datafusion::execution::RecordBatchStream;
use modelardb_storage::parser::tokenize_and_parse_sql_expression;
use modelardb_types::types::{ColumnMetadata, ErrorBound, GeneratedColumn, TableMetadata};

use crate::error::{ModelarDbEmbeddedError, Result};
use crate::record_batch_stream_to_record_batch;

/// Different types of ModelarDB instances that the Operations API can interact with.
#[derive(Debug)]
pub enum ModelarDBType {
    SingleEdge,
    ClusterEdge,
    ClusterCloud,
    DataFolder,
}

impl FromStr for ModelarDBType {
    type Err = ModelarDbEmbeddedError;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "SingleEdge" => Ok(ModelarDBType::SingleEdge),
            "ClusterEdge" => Ok(ModelarDBType::ClusterEdge),
            "ClusterCloud" => Ok(ModelarDBType::ClusterCloud),
            "DataFolder" => Ok(ModelarDBType::DataFolder),
            _ => Err(ModelarDbEmbeddedError::InvalidArgument(format!(
                "'{value}' is not a valid value for ModelarDBType."
            ))),
        }
    }
}

/// Trait for interacting with ModelarDB, either through an Apache Arrow Flight server or a data
/// folder.
#[async_trait]
pub trait Operations: Sync + Send {
    /// Returns the [`Operations`] instance as [`Any`] so that it can be downcast to a specific
    /// implementation.
    fn as_any(&self) -> &dyn Any;

    /// Returns the type of the ModelarDB instance that this [`Operations`] instance interacts with.
    async fn modelardb_type(&mut self) -> Result<ModelarDBType>;

    /// Creates a table with the name in `table_name`, the columns in `schema`, the error bounds in
    /// `error_bounds`, and the generated column expressions in `generated_columns`. Columns without
    /// an error bound or a generated column expression are stored losslessly.
    async fn create(
        &mut self,
        table_name: &str,
        schema: Schema,
        error_bounds: HashMap<String, ErrorBound>,
        generated_columns: HashMap<String, String>,
    ) -> Result<()>;

    /// Returns the name of all the tables.
    async fn tables(&mut self) -> Result<Vec<String>>;

    /// Returns the schema of the table with the name in `table_name`.
    async fn schema(&mut self, table_name: &str) -> Result<Schema>;

    /// Writes the data in `data` to the table with the name in `table_name`. The error bounds of
    /// the table are applied to the data.
    async fn write(&mut self, table_name: &str, data: RecordBatch) -> Result<()>;

    /// Executes the SQL in `sql` and returns the result as a [`RecordBatchStream`].
    async fn read(&mut self, sql: &str) -> Result<Pin<Box<dyn RecordBatchStream + Send>>>;

    /// Executes the SQL in `sql` and writes the result to the table with the name in
    /// `target_table_name` in `target` with [`Operations::write()`]. The error bounds of the target
    /// table are applied to the result, so data copied from a table with error bounds can deviate
    /// more than either bound. If the SQL could not be executed or the result could not be written
    /// to the target table, [`ModelarDbEmbeddedError`] is returned.
    async fn copy(
        &mut self,
        sql: &str,
        target: &mut dyn Operations,
        target_table_name: &str,
    ) -> Result<()> {
        let record_batch_stream = self.read(sql).await?;
        let record_batch = record_batch_stream_to_record_batch(record_batch_stream).await?;

        // An empty result is not written since there is nothing to copy.
        if record_batch.num_rows() == 0 {
            return Ok(());
        }

        target.write(target_table_name, record_batch).await
    }

    /// Move all data from the table with the name in `source_table_name` in `self` to the table
    /// with the name in `target_table_name` in `target` by writing the stored columns to `target`
    /// and then removing them from the source table. Data written to the source table during the
    /// move is not removed. The error bounds of the target table are applied to the data, so data
    /// moved from a table with error bounds can deviate more than either bound.
    async fn r#move(
        &mut self,
        source_table_name: &str,
        target: &mut dyn Operations,
        target_table_name: &str,
    ) -> Result<()>;

    /// Truncate the table with the name in `table_name`.
    async fn truncate(&mut self, table_name: &str) -> Result<()>;

    /// Drop the table with the name in `table_name`.
    async fn drop(&mut self, table_name: &str) -> Result<()>;

    /// Vacuum the table with the name in `table_name` by deleting stale files that are older than
    /// `maybe_retention_period_in_seconds` seconds. If a retention period is not given, the
    /// default retention period of 7 days is used.
    async fn vacuum(
        &mut self,
        table_name: &str,
        maybe_retention_period_in_seconds: Option<u64>,
    ) -> Result<()>;

    /// Optimize the table with the name in `table_name` by merging its many small files into
    /// fewer larger files of approximately `maybe_target_size_in_bytes` bytes. If a target size is
    /// not given, the default target size of 64 MiB is used.
    async fn optimize(
        &mut self,
        table_name: &str,
        maybe_target_size_in_bytes: Option<u64>,
    ) -> Result<()>;
}

/// Return the [`TableMetadata`] of the table with `table_name`, the columns in `schema`, the error
/// bounds in `error_bounds`, and the generated column expressions in `generated_columns`. Columns
/// without an error bound or a generated column expression are stored losslessly. Strings and
/// binaries use view types since Delta Lake writes and returns them as view types. If a column has
/// both an error bound and a generated column expression, a name in `error_bounds` or
/// `generated_columns` is not a column in `schema`, or the metadata is invalid,
/// [`ModelarDbEmbeddedError`] is returned.
fn try_new_table_metadata(
    table_name: &str,
    schema: Schema,
    mut error_bounds: HashMap<String, ErrorBound>,
    mut generated_columns: HashMap<String, String>,
) -> Result<TableMetadata> {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| {
            let data_type = match field.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
                DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
                data_type => data_type.clone(),
            };

            field.as_ref().clone().with_data_type(data_type)
        })
        .collect();

    let query_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let df_query_schema: DFSchema = query_schema.clone().try_into()?;

    let mut column_metadata = Vec::with_capacity(query_schema.fields().len());
    for field in query_schema.fields() {
        let maybe_error_bound = error_bounds.remove(field.name());
        let maybe_sql_expr = generated_columns.remove(field.name());

        let metadata = match (maybe_error_bound, maybe_sql_expr) {
            (Some(_error_bound), Some(_sql_expr)) => {
                return Err(ModelarDbEmbeddedError::InvalidArgument(format!(
                    "The column '{}' cannot have both an error bound and a generated column \
                     expression.",
                    field.name()
                )));
            }
            (Some(error_bound), None) => ColumnMetadata::Stored(error_bound),
            (None, Some(sql_expr)) => {
                let expr = tokenize_and_parse_sql_expression(&sql_expr, &df_query_schema)?;
                let generated_column = GeneratedColumn::try_from_expr(expr, &df_query_schema)?;
                ColumnMetadata::Generated(generated_column)
            }
            (None, None) => ColumnMetadata::Stored(ErrorBound::Lossless),
        };

        column_metadata.push(metadata);
    }

    // The names that are left are not columns in the schema. They are sorted so the error message
    // does not depend on the order of the maps.
    let mut unknown_column_names: Vec<String> = error_bounds
        .into_keys()
        .chain(generated_columns.into_keys())
        .map(|column_name| format!("'{column_name}'"))
        .collect();

    if !unknown_column_names.is_empty() {
        unknown_column_names.sort();
        unknown_column_names.dedup();

        return Err(ModelarDbEmbeddedError::InvalidArgument(format!(
            "The schema does not contain {}.",
            unknown_column_names.join(", ")
        )));
    }

    TableMetadata::try_new(table_name.to_owned(), query_schema, column_metadata)
        .map_err(|error| error.into())
}
