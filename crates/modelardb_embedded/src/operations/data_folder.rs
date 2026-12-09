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

//! Operations for reading from and writing to ModelarDB data folders. The operations only know the
//! tables that existed when the data folder was opened and the tables created through it, so a
//! table created by another process afterward is not known until the data folder is opened again.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::pin::Pin;
use std::result::Result as StdResult;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute;
use arrow::datatypes::Schema;
use async_trait::async_trait;
use datafusion::datasource::sink::DataSink;
use datafusion::error::DataFusionError;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use modelardb_storage::data_folder::DataFolder;
use modelardb_types::types::{ErrorBound, TableMetadata};

use crate::error::{ModelarDbEmbeddedError, Result};
use crate::operations::{ModelarDBType, Operations, try_new_table_metadata};

/// [`DataSink`] that rejects INSERT statements passed to [`DataFolder::read()`].
pub struct DataFolderDataSink {
    /// The schema of the data sink is empty since it rejects everything.
    schema: Arc<Schema>,
}

impl DataFolderDataSink {
    pub fn new() -> Self {
        Self {
            schema: Arc::new(Schema::empty()),
        }
    }
}

impl Default for DataFolderDataSink {
    // Trait implemented to silence clippy warning.
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl DataSink for DataFolderDataSink {
    /// Return [`None`] as the [`DataSink`] collects no metrics.
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    /// Return the [`DataSink's`](DataSink) schema.
    fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Return a [`DataFusionError`] as INSERT is not supported.
    async fn write_all(
        &self,
        _data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> StdResult<u64, DataFusionError> {
        Err(DataFusionError::Execution(
            "INSERT is not supported, use DataFolder.write() to insert data.".to_owned(),
        ))
    }
}

impl Debug for DataFolderDataSink {
    /// Write a string-based representation of the [`DataSink`] to `f`. Returns
    /// `Err` if `std::write` cannot format the string and write it to `f`.
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "DataFolderDataSink")
    }
}

impl DisplayAs for DataFolderDataSink {
    /// Write a string-based representation of the [`DataSink`] to `f`. Returns
    /// `Err` if `std::write` cannot format the string and write it to `f`.
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "DataFolderDataSink")
    }
}

#[async_trait]
impl Operations for DataFolder {
    /// Return `self` as [`Any`] so it can be downcast.
    fn as_any(&self) -> &dyn Any {
        self
    }

    /// Returns that the ModelarDB instance is a data folder.
    async fn modelardb_type(&mut self) -> Result<ModelarDBType> {
        Ok(ModelarDBType::DataFolder)
    }

    /// Creates a table with the name in `table_name`, the columns in `schema`, the error bounds in
    /// `error_bounds`, and the generated column expressions in `generated_columns`. If the metadata
    /// of the table is invalid or the table could not be created or registered with Apache
    /// DataFusion, [`ModelarDbEmbeddedError`] is returned.
    async fn create(
        &mut self,
        table_name: &str,
        schema: Schema,
        error_bounds: HashMap<String, ErrorBound>,
        generated_columns: HashMap<String, String>,
    ) -> Result<()> {
        let table_metadata = Arc::new(try_new_table_metadata(
            table_name,
            schema,
            error_bounds,
            generated_columns,
        )?);

        let delta_table = self.create_table(&table_metadata).await?;
        let data_sink = Arc::new(DataFolderDataSink::new());

        modelardb_storage::register_table(
            self.session_context(),
            delta_table,
            table_metadata,
            data_sink,
        )
        .await?;

        Ok(())
    }

    /// Returns the name of all the tables registered with the data folder, sorted by name.
    async fn tables(&mut self) -> Result<Vec<String>> {
        let mut table_names = self
            .session_context()
            .catalog("datafusion")
            .expect("The datafusion catalog should always exist.")
            .schema("public")
            .expect("The public schema should always exist.")
            .table_names();

        table_names.sort();

        Ok(table_names)
    }

    /// Returns the schema of the table with the name in `table_name`. If the table does not exist,
    /// [`ModelarDbEmbeddedError`] is returned.
    async fn schema(&mut self, table_name: &str) -> Result<Schema> {
        let table_metadata = registered_table_metadata(self, table_name).await?;
        Ok(table_metadata.schema_with_column_metadata()?)
    }

    /// Writes the data in `data` to the table with the name in `table_name` after applying the
    /// error bounds of the table to it. If `data` is empty, the schema of `data` does not match the
    /// stored schema of the table, or the data could not be written to the table,
    /// [`ModelarDbEmbeddedError`] is returned.
    async fn write(&mut self, table_name: &str, data: RecordBatch) -> Result<()> {
        if data.num_rows() == 0 {
            return Err(ModelarDbEmbeddedError::InvalidArgument(
                "The data is empty.".to_owned(),
            ));
        }

        let table_metadata = registered_table_metadata(self, table_name).await?;

        if !schemas_are_compatible(&data.schema(), &table_metadata.stored_schema) {
            return Err(ModelarDbEmbeddedError::InvalidArgument(format!(
                "The data does not match the schema of the table '{table_name}'."
            )));
        }

        // Delta Lake requires the same nullability as the table, so the data is given the stored
        // schema since a non-nullable column can be written to a nullable column.
        let data = RecordBatch::try_new(
            table_metadata.stored_schema.clone(),
            data.columns().to_vec(),
        )?;

        let data = modelardb_compression::apply_error_bounds(&table_metadata, data)?;
        self.write_record_batches(table_name, &[data], HashSet::new())
            .await?;

        Ok(())
    }

    /// Executes the SQL in `sql` and returns the result as a [`RecordBatchStream`]. If the SQL
    /// could not be executed, [`ModelarDbEmbeddedError`] is returned.
    async fn read(&mut self, sql: &str) -> Result<Pin<Box<dyn RecordBatchStream + Send>>> {
        let data_frame = self.session_context().sql(sql).await?;

        data_frame
            .execute_stream()
            .await
            .map_err(|error| error.into())
    }

    /// Move all data from the table with the name in `source_table_name` in `self` to the table
    /// with the name in `target_table_name` in `target` by writing the stored columns to `target`
    /// with [`Operations::write()`] and then removing the files that were written from the source
    /// table. Data written to the source table during the move is not removed. The error bounds of
    /// the target table are applied to the data. If the source table does not exist, the data could
    /// not be written to the target table, or the files could not be removed from the source table,
    /// [`ModelarDbEmbeddedError`] is returned.
    async fn r#move(
        &mut self,
        source_table_name: &str,
        target: &mut dyn Operations,
        target_table_name: &str,
    ) -> Result<()> {
        // Check that the source table exists and give a consistent error message if it does not.
        registered_table_metadata(self, source_table_name).await?;

        // The files to remove are read from the same version as the data, so files added after it
        // are not removed. The Delta Lake table only contains the stored columns.
        let (record_batches, file_paths) = self
            .read_record_batches_and_file_paths(source_table_name)
            .await?;

        // An empty table is neither written nor changed since there is nothing to move.
        if file_paths.is_empty() {
            return Ok(());
        }

        let record_batch = compute::concat_batches(&record_batches[0].schema(), &record_batches)?;

        target.write(target_table_name, record_batch).await?;

        self.remove_files(source_table_name, &file_paths)
            .await
            .map_err(|error| error.into())
    }

    /// Truncate the table with the name in `table_name` by deleting the table data in the Delta
    /// Lake. If the table does not exist or the data could not be deleted,
    /// [`ModelarDbEmbeddedError`] is returned.
    async fn truncate(&mut self, table_name: &str) -> Result<()> {
        // Check that the table exists and give a consistent error message if it does not.
        registered_table_metadata(self, table_name).await?;

        self.truncate_table(table_name)
            .await
            .map_err(|error| error.into())
    }

    /// Drop the table with the name in `table_name` by deleting the table metadata and all the
    /// table files from the Delta Lake and then deregistering the table from the Apache DataFusion
    /// session. If the table does not exist, could not be dropped, or could not be deregistered,
    /// [`ModelarDbEmbeddedError`] is returned.
    async fn drop(&mut self, table_name: &str) -> Result<()> {
        // Check that the table exists and give a consistent error message if it does not.
        registered_table_metadata(self, table_name).await?;

        // The table is dropped before it is deregistered, so it is still registered if it could
        // not be dropped.
        self.drop_table(table_name).await?;
        self.session_context().deregister_table(table_name)?;

        Ok(())
    }

    /// Vacuum the table with the name in `table_name` by deleting stale files that are older than
    /// `maybe_retention_period_in_seconds` seconds. If a retention period is not given, the
    /// default retention period of 7 days is used. If the table does not exist, the table could
    /// not be vacuumed, or the retention period is larger than
    /// [`MAX_RETENTION_PERIOD_IN_SECONDS`](modelardb_types::types::MAX_RETENTION_PERIOD_IN_SECONDS),
    /// [`ModelarDbEmbeddedError`] is returned.
    async fn vacuum(
        &mut self,
        table_name: &str,
        maybe_retention_period_in_seconds: Option<u64>,
    ) -> Result<()> {
        // Check that the table exists and give a consistent error message if it does not.
        registered_table_metadata(self, table_name).await?;

        self.vacuum_table(table_name, maybe_retention_period_in_seconds)
            .await
            .map_err(|error| error.into())
    }

    /// Optimize the table with the name in `table_name` by merging its many small files into
    /// fewer larger files of approximately `maybe_target_size_in_bytes` bytes. If a target size is
    /// not given, the default target size of 64 MiB is used. If the table does not exist, the table
    /// could not be optimized, or the target size is zero, [`ModelarDbEmbeddedError`] is returned.
    async fn optimize(
        &mut self,
        table_name: &str,
        maybe_target_size_in_bytes: Option<u64>,
    ) -> Result<()> {
        // Check that the table exists and give a consistent error message if it does not.
        registered_table_metadata(self, table_name).await?;

        self.optimize_table(table_name, maybe_target_size_in_bytes)
            .await
            .map_err(|error| error.into())
    }
}

/// Return the [`TableMetadata`] of the table with `table_name` if it is registered in
/// `data_folder`, otherwise [`ModelarDbEmbeddedError`] is returned.
async fn registered_table_metadata(
    data_folder: &DataFolder,
    table_name: &str,
) -> Result<Arc<TableMetadata>> {
    data_folder
        .table_metadata_for_registered_table(table_name)
        .await
        .ok_or_else(|| {
            ModelarDbEmbeddedError::InvalidArgument(format!(
                "Table with name '{table_name}' does not exist."
            ))
        })
}

/// Compare `source_schema` and `target_schema` and return [`true`] if they have the same number of
/// columns, their columns have the same names and types, and their columns nullability is less or
/// equally restrictive in `source_schema`. Otherwise [`false`] is returned.
fn schemas_are_compatible(source_schema: &Schema, target_schema: &Schema) -> bool {
    let source_fields = source_schema.fields();
    let target_fields = target_schema.fields();

    if source_fields.len() != target_fields.len() {
        return false;
    }

    for index in 0..source_fields.len() {
        let source_field = &source_fields[index];
        let target_field = &target_fields[index];

        if source_field.name() != target_field.name()
            || source_field.data_type() != target_field.data_type()
        {
            return false;
        }

        if source_field.is_nullable() && !target_field.is_nullable() {
            return false;
        }
    }

    true
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::StringViewArray;
    use arrow::compute::kernels::numeric;
    use arrow::datatypes::{ArrowPrimitiveType, DataType, Field};
    use modelardb_test::table::{self, TABLE_NAME, files_in_table_folder};
    use modelardb_types::types::{ArrowTimestamp, ArrowValue, TimestampArray, ValueArray};
    use tempfile::TempDir;

    use crate::record_batch_stream_to_record_batch;

    const MISSING_TABLE_NAME: &str = "missing_table";
    const LOSSLESS_TABLE_NAME: &str = "lossless_table";

    // Values with more mantissa bits than the error bounds of the table need, so the error bounds
    // change them when they are written.
    const VALUES: [f32; 3] = [100.12346, -37.65432, 2500.9875];

    // Tests for create().
    #[tokio::test]
    async fn test_create_table() {
        let (_temp_dir, data_folder) = create_data_folder_with_table().await;

        assert_table_exists(&data_folder, TABLE_NAME).await;
        assert_eq!(
            *registered_table_metadata(&data_folder, TABLE_NAME)
                .await
                .unwrap(),
            table::table_metadata()
        );
    }

    #[tokio::test]
    async fn test_create_table_with_strings_and_binaries() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let schema = Schema::new(vec![
            Field::new("timestamp", ArrowTimestamp::DATA_TYPE, true),
            Field::new("utf8", DataType::Utf8, true),
            Field::new("large_utf8", DataType::LargeUtf8, true),
            Field::new("binary", DataType::Binary, true),
            Field::new("large_binary", DataType::LargeBinary, true),
        ]);

        data_folder
            .create(TABLE_NAME, schema, HashMap::new(), HashMap::new())
            .await
            .unwrap();

        // Strings and binaries use view types since Delta Lake writes and returns view types.
        let schema = data_folder.schema(TABLE_NAME).await.unwrap();
        let data_types: Vec<&DataType> = schema
            .fields()
            .iter()
            .map(|field| field.data_type())
            .collect();

        assert_eq!(
            data_types,
            vec![
                &ArrowTimestamp::DATA_TYPE,
                &DataType::Utf8View,
                &DataType::Utf8View,
                &DataType::BinaryView,
                &DataType::BinaryView
            ]
        );
    }

    #[tokio::test]
    async fn test_create_table_with_error_bound_and_generated_column_for_same_column() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let mut error_bounds = error_bounds();
        error_bounds.insert(
            "generated_value".to_owned(),
            ErrorBound::try_new_absolute(1.0).unwrap(),
        );

        let result = data_folder
            .create(
                TABLE_NAME,
                query_schema(),
                error_bounds,
                generated_columns(),
            )
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid Argument Error: The column 'generated_value' cannot have both an error bound \
             and a generated column expression."
        );
    }

    #[tokio::test]
    async fn test_create_table_with_columns_not_in_schema() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let mut error_bounds = error_bounds();
        error_bounds.insert(
            "missing_value".to_owned(),
            ErrorBound::try_new_absolute(1.0).unwrap(),
        );

        let mut generated_columns = generated_columns();
        generated_columns.insert("missing_generated_value".to_owned(), "1.0".to_owned());

        let result = data_folder
            .create(TABLE_NAME, query_schema(), error_bounds, generated_columns)
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid Argument Error: The schema does not contain 'missing_generated_value', \
             'missing_value'."
        );
    }

    #[tokio::test]
    async fn test_create_table_with_invalid_generated_column() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let generated_columns = HashMap::from([(
            "generated_value".to_owned(),
            "absolute_value + missing_value".to_owned(),
        )]);

        let result = data_folder
            .create(
                TABLE_NAME,
                query_schema(),
                error_bounds(),
                generated_columns,
            )
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "ModelarDB Storage Error: DataFusion Error: Schema error: No field named missing_value. \
             Did you mean 'lossless_value'?\nValid fields are timestamp, lossless_value, \
             absolute_value, generated_value, relative_value, text_value."
        );
    }

    #[tokio::test]
    async fn test_create_table_with_empty_schema() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let result = data_folder
            .create(TABLE_NAME, Schema::empty(), HashMap::new(), HashMap::new())
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "ModelarDB Types Error: Invalid Argument Error: There needs to be at least one stored \
             column."
        );
    }

    #[tokio::test]
    async fn test_create_existing_table() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        let result = data_folder
            .create(
                TABLE_NAME,
                query_schema(),
                error_bounds(),
                generated_columns(),
            )
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "ModelarDB Storage Error: Delta Lake Error: Generic error: \
            A Delta Lake table already exists at that location."
        );
    }

    // Tests for tables().
    #[tokio::test]
    async fn test_tables() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        assert!(data_folder.tables().await.unwrap().is_empty());

        data_folder
            .create(
                TABLE_NAME,
                query_schema(),
                error_bounds(),
                generated_columns(),
            )
            .await
            .unwrap();
        create_lossless_table(&mut data_folder).await;

        assert_eq!(
            data_folder.tables().await.unwrap(),
            vec![LOSSLESS_TABLE_NAME, TABLE_NAME]
        );
    }

    // Tests for schema().
    #[tokio::test]
    async fn test_schema() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        let schema = data_folder.schema(TABLE_NAME).await.unwrap();

        // The schema should include the error bound or generated expression of each column.
        assert_eq!(
            schema,
            table::table_metadata()
                .schema_with_column_metadata()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn test_schema_of_missing_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let result = data_folder.schema(MISSING_TABLE_NAME).await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
    }

    // Tests for write().
    #[tokio::test]
    async fn test_write() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        data_folder
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();

        // The error bounds of the table should have been applied to the data once.
        assert_eq!(
            read_stored_columns(&mut data_folder, TABLE_NAME).await,
            apply_error_bounds(stored_record_batch())
        );
        assert_ne!(
            read_stored_columns(&mut data_folder, TABLE_NAME).await,
            stored_record_batch()
        );
    }

    #[tokio::test]
    async fn test_write_data_with_non_nullable_columns() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        let stored_record_batch = stored_record_batch();
        let non_nullable_fields: Vec<Field> = stored_record_batch
            .schema()
            .fields()
            .iter()
            .map(|field| Field::clone(field).with_nullable(false))
            .collect();
        let non_nullable_record_batch = RecordBatch::try_new(
            Arc::new(Schema::new(non_nullable_fields)),
            stored_record_batch.columns().to_vec(),
        )
        .unwrap();

        data_folder
            .write(TABLE_NAME, non_nullable_record_batch)
            .await
            .unwrap();

        assert_eq!(
            read_stored_columns(&mut data_folder, TABLE_NAME).await,
            apply_error_bounds(stored_record_batch)
        );
    }

    #[tokio::test]
    async fn test_write_empty_data() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        let empty_data = RecordBatch::new_empty(table::table_metadata().stored_schema);
        let result = data_folder.write(TABLE_NAME, empty_data).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "Invalid Argument Error: The data is empty."
        );
    }

    #[tokio::test]
    async fn test_write_data_with_invalid_schema() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        let result = data_folder.write(TABLE_NAME, lossless_record_batch()).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Invalid Argument Error: The data does not match the schema of the table \
                 '{TABLE_NAME}'."
            )
        );
    }

    #[tokio::test]
    async fn test_write_data_with_columns_in_wrong_order() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        // The swapped columns have the type but different names.
        let stored_record_batch = stored_record_batch();
        let swapped_record_batch = stored_record_batch.project(&[0, 2, 1, 3, 4]).unwrap();
        let result = data_folder.write(TABLE_NAME, swapped_record_batch).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Invalid Argument Error: The data does not match the schema of the table \
                 '{TABLE_NAME}'."
            )
        );
    }

    #[tokio::test]
    async fn test_write_to_missing_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let result = data_folder
            .write(MISSING_TABLE_NAME, stored_record_batch())
            .await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
    }

    // Tests for read().
    #[tokio::test]
    async fn test_read() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        data_folder
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();

        let sql = format!("SELECT * FROM {TABLE_NAME} ORDER BY timestamp");
        let result = data_folder_read(&mut data_folder, &sql).await.unwrap();

        // The generated column is computed from the stored columns after the error bounds were
        // applied to them.
        let stored_columns = apply_error_bounds(stored_record_batch());
        let generated_values =
            numeric::add(stored_columns.column(2), stored_columns.column(3)).unwrap();

        let expected_result = RecordBatch::try_new(
            Arc::new(query_schema()),
            vec![
                stored_columns.column(0).clone(),
                stored_columns.column(1).clone(),
                stored_columns.column(2).clone(),
                generated_values,
                stored_columns.column(3).clone(),
                stored_columns.column(4).clone(),
            ],
        )
        .unwrap();

        assert_eq!(result, expected_result);
    }

    #[tokio::test]
    async fn test_read_empty_table() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        let sql = format!("SELECT * FROM {TABLE_NAME}");
        let result = data_folder_read(&mut data_folder, &sql).await.unwrap();

        assert_eq!(result, RecordBatch::new_empty(Arc::new(Schema::empty())));
    }

    #[tokio::test]
    async fn test_read_missing_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let sql = format!("SELECT * FROM {MISSING_TABLE_NAME}");
        let result = data_folder_read(&mut data_folder, &sql).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "DataFusion Error: Error during planning: \
                table 'datafusion.public.{MISSING_TABLE_NAME}' not found"
            )
        );
    }

    // Tests for copy().
    #[tokio::test]
    async fn test_copy() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        source
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();

        source
            .copy(&stored_columns_sql(TABLE_NAME), &mut target, TABLE_NAME)
            .await
            .unwrap();

        // The data is copied like a normal write, so the error bounds of the target table are
        // applied to the data again.
        assert_eq!(
            read_stored_columns(&mut target, TABLE_NAME).await,
            apply_error_bounds(apply_error_bounds(stored_record_batch()))
        );

        // The data in the source table is not changed.
        assert_eq!(
            read_stored_columns(&mut source, TABLE_NAME).await,
            apply_error_bounds(stored_record_batch())
        );
    }

    #[tokio::test]
    async fn test_copy_empty_result() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        source
            .copy(&stored_columns_sql(TABLE_NAME), &mut target, TABLE_NAME)
            .await
            .unwrap();

        assert_eq!(active_file_count(&target, TABLE_NAME).await, 0);
    }

    #[tokio::test]
    async fn test_copy_with_invalid_schema() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        source
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();

        // SELECT * includes the generated column, so the result does not match the stored schema of
        // the target table.
        let sql = format!("SELECT * FROM {TABLE_NAME}");
        let result = source.copy(&sql, &mut target, TABLE_NAME).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Invalid Argument Error: The data does not match the schema of the table \
                 '{TABLE_NAME}'."
            )
        );
        assert_eq!(active_file_count(&target, TABLE_NAME).await, 0);
    }

    #[tokio::test]
    async fn test_copy_to_missing_table() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        source
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();

        let result = source
            .copy(
                &stored_columns_sql(TABLE_NAME),
                &mut target,
                MISSING_TABLE_NAME,
            )
            .await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
    }

    #[tokio::test]
    async fn test_copy_from_missing_table() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        let result = source
            .copy(
                &stored_columns_sql(MISSING_TABLE_NAME),
                &mut target,
                TABLE_NAME,
            )
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "DataFusion Error: Error during planning: \
                table 'datafusion.public.{MISSING_TABLE_NAME}' not found"
            )
        );
    }

    // Tests for move().
    #[tokio::test]
    async fn test_move() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        source
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();

        source
            .r#move(TABLE_NAME, &mut target, TABLE_NAME)
            .await
            .unwrap();

        // The data is moved like a normal write, so the error bounds of the target table are
        // applied to the data again.
        assert_eq!(
            read_stored_columns(&mut target, TABLE_NAME).await,
            apply_error_bounds(apply_error_bounds(stored_record_batch()))
        );

        // The data is removed from the source table, but the table still exists.
        assert_eq!(active_file_count(&source, TABLE_NAME).await, 0);
        assert_table_exists(&source, TABLE_NAME).await;
    }

    #[tokio::test]
    async fn test_move_empty_table() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        let source_version = source.delta_table(TABLE_NAME).await.unwrap().version();

        source
            .r#move(TABLE_NAME, &mut target, TABLE_NAME)
            .await
            .unwrap();

        // Nothing is written to the target table and nothing is committed to the source table.
        assert_eq!(active_file_count(&target, TABLE_NAME).await, 0);
        assert_eq!(
            source.delta_table(TABLE_NAME).await.unwrap().version(),
            source_version
        );
    }

    #[tokio::test]
    async fn test_move_to_table_with_invalid_schema() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;
        create_lossless_table(&mut target).await;

        source
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();

        let result = source
            .r#move(TABLE_NAME, &mut target, LOSSLESS_TABLE_NAME)
            .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Invalid Argument Error: The data does not match the schema of the table \
                 '{LOSSLESS_TABLE_NAME}'."
            )
        );
        assert_table_not_moved(&mut source, &target, LOSSLESS_TABLE_NAME).await;
    }

    #[tokio::test]
    async fn test_move_to_missing_table() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        source
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();

        let result = source
            .r#move(TABLE_NAME, &mut target, MISSING_TABLE_NAME)
            .await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
        assert_table_not_moved(&mut source, &target, TABLE_NAME).await;
    }

    #[tokio::test]
    async fn test_move_from_missing_table() {
        let (_temp_dir, mut source) = create_data_folder_with_table().await;
        let (_temp_dir, mut target) = create_data_folder_with_table().await;

        let result = source
            .r#move(MISSING_TABLE_NAME, &mut target, TABLE_NAME)
            .await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
    }

    // Tests for truncate().
    #[tokio::test]
    async fn test_truncate() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        data_folder
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();
        assert_eq!(active_file_count(&data_folder, TABLE_NAME).await, 1);

        data_folder.truncate(TABLE_NAME).await.unwrap();

        assert_eq!(active_file_count(&data_folder, TABLE_NAME).await, 0);
        assert_table_exists(&data_folder, TABLE_NAME).await;
    }

    #[tokio::test]
    async fn test_truncate_missing_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let result = data_folder.truncate(MISSING_TABLE_NAME).await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
    }

    // Tests for drop().
    #[tokio::test]
    async fn test_drop() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        data_folder.drop(TABLE_NAME).await.unwrap();

        // Verify that the table was deregistered from Apache DataFusion.
        assert!(
            !data_folder
                .session_context()
                .table_exist(TABLE_NAME)
                .unwrap()
        );

        // Verify that the table was dropped from the Delta Lake.
        assert!(!data_folder.table_exists(TABLE_NAME).await.unwrap());
        assert!(data_folder.delta_table(TABLE_NAME).await.is_err());
    }

    #[tokio::test]
    async fn test_drop_missing_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let result = data_folder.drop(MISSING_TABLE_NAME).await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
    }

    // Tests for vacuum().
    #[tokio::test]
    async fn test_vacuum() {
        let (temp_dir, mut data_folder) = create_data_folder_with_table().await;

        data_folder
            .write(TABLE_NAME, stored_record_batch())
            .await
            .unwrap();
        data_folder.truncate(TABLE_NAME).await.unwrap();

        // The stale Apache Parquet file should still exist on disk alongside the _delta_log folder.
        assert_eq!(files_in_table_folder(&temp_dir).len(), 2);

        data_folder.vacuum(TABLE_NAME, Some(0)).await.unwrap();

        // Only the _delta_log folder should remain.
        assert_eq!(files_in_table_folder(&temp_dir), vec!["_delta_log"]);
    }

    #[tokio::test]
    async fn test_vacuum_missing_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let result = data_folder.vacuum(MISSING_TABLE_NAME, None).await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
    }

    // Tests for optimize().
    #[tokio::test]
    async fn test_optimize() {
        let (_temp_dir, mut data_folder) = create_data_folder_with_table().await;

        // Each write is a separate commit, so four writes produce four small files.
        for _ in 0..4 {
            data_folder
                .write(TABLE_NAME, stored_record_batch())
                .await
                .unwrap();
        }
        assert_eq!(active_file_count(&data_folder, TABLE_NAME).await, 4);

        data_folder.optimize(TABLE_NAME, None).await.unwrap();

        // The small files should be merged into a single active file.
        assert_eq!(active_file_count(&data_folder, TABLE_NAME).await, 1);
    }

    #[tokio::test]
    async fn test_optimize_missing_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        let result = data_folder.optimize(MISSING_TABLE_NAME, None).await;

        assert_eq!(result.unwrap_err().to_string(), missing_table_error());
    }

    async fn create_data_folder_with_table() -> (TempDir, DataFolder) {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut data_folder = DataFolder::open_local(temp_dir.path()).await.unwrap();

        data_folder
            .create(
                TABLE_NAME,
                query_schema(),
                error_bounds(),
                generated_columns(),
            )
            .await
            .unwrap();

        (temp_dir, data_folder)
    }

    async fn create_lossless_table(data_folder: &mut DataFolder) {
        data_folder
            .create(
                LOSSLESS_TABLE_NAME,
                lossless_record_batch().schema().as_ref().clone(),
                HashMap::new(),
                HashMap::new(),
            )
            .await
            .unwrap();
    }

    fn query_schema() -> Schema {
        table::table_metadata().query_schema.as_ref().clone()
    }

    fn error_bounds() -> HashMap<String, ErrorBound> {
        HashMap::from([
            (
                "absolute_value".to_owned(),
                ErrorBound::try_new_absolute(1.0).unwrap(),
            ),
            (
                "relative_value".to_owned(),
                ErrorBound::try_new_relative(5.0).unwrap(),
            ),
        ])
    }

    fn generated_columns() -> HashMap<String, String> {
        HashMap::from([(
            "generated_value".to_owned(),
            "absolute_value + relative_value".to_owned(),
        )])
    }

    fn stored_record_batch() -> RecordBatch {
        RecordBatch::try_new(
            table::table_metadata().stored_schema,
            vec![
                Arc::new(TimestampArray::from(vec![0, 1, 2])),
                Arc::new(ValueArray::from(VALUES.to_vec())),
                Arc::new(ValueArray::from(VALUES.to_vec())),
                Arc::new(ValueArray::from(VALUES.to_vec())),
                Arc::new(StringViewArray::from(vec!["0", "1", "2"])),
            ],
        )
        .unwrap()
    }

    fn lossless_record_batch() -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("timestamp", ArrowTimestamp::DATA_TYPE, true),
            Field::new("value", ArrowValue::DATA_TYPE, true),
        ]);

        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(TimestampArray::from(vec![0, 1, 2])),
                Arc::new(ValueArray::from(VALUES.to_vec())),
            ],
        )
        .unwrap()
    }

    fn apply_error_bounds(record_batch: RecordBatch) -> RecordBatch {
        modelardb_compression::apply_error_bounds(&table::table_metadata(), record_batch).unwrap()
    }

    fn stored_columns_sql(table_name: &str) -> String {
        format!(
            "SELECT timestamp, lossless_value, absolute_value, relative_value, text_value \
             FROM {table_name}"
        )
    }

    async fn read_stored_columns(data_folder: &mut DataFolder, table_name: &str) -> RecordBatch {
        let sql = format!("{} ORDER BY timestamp", stored_columns_sql(table_name));
        data_folder_read(data_folder, &sql).await.unwrap()
    }

    async fn data_folder_read(data_folder: &mut DataFolder, sql: &str) -> Result<RecordBatch> {
        let record_batch_stream = data_folder.read(sql).await?;
        record_batch_stream_to_record_batch(record_batch_stream).await
    }

    async fn active_file_count(data_folder: &DataFolder, table_name: &str) -> usize {
        let delta_table = data_folder.delta_table(table_name).await.unwrap();
        delta_table.get_file_uris().unwrap().count()
    }

    async fn assert_table_exists(data_folder: &DataFolder, table_name: &str) {
        // Verify that the table exists in the Delta Lake.
        assert!(data_folder.table_exists(table_name).await.unwrap());
        assert!(data_folder.delta_table(table_name).await.is_ok());

        // Verify that the table is registered with Apache DataFusion.
        assert!(
            data_folder
                .session_context()
                .table_exist(table_name)
                .unwrap()
        );
    }

    async fn assert_table_not_moved(
        source: &mut DataFolder,
        target: &DataFolder,
        target_table_name: &str,
    ) {
        assert_eq!(
            read_stored_columns(source, TABLE_NAME).await,
            apply_error_bounds(stored_record_batch())
        );
        assert_eq!(active_file_count(target, target_table_name).await, 0);
    }

    fn missing_table_error() -> String {
        format!("Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist.")
    }
}
