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

//! Bulkloader for reading and writing ModelarDB data folders.

use std::io;
use std::io::Write;
use std::pin::Pin;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::kernels;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use clap::{Parser, Subcommand};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::ListingOptions;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::RecordBatchStream;
use datafusion::object_store::ObjectStoreExt;
use datafusion::prelude::SessionContext;
use delta_kernel::engine::arrow_conversion::TryIntoKernel;
use deltalake::kernel::StructField;
use deltalake::logstore::object_store::local::LocalFileSystem;
use deltalake::operations::create::CreateBuilder;
use deltalake::{ObjectStore, Path};
use futures::stream::{Stream, StreamExt};
use modelardb_embedded::error::{ModelarDbEmbeddedError, Result};
use modelardb_embedded::operations::Operations;
use modelardb_embedded::operations::data_folder::DataFolderDataSink;
use modelardb_storage::data_folder::DataFolder;
use modelardb_storage::data_folder::delta_table_writer::DeltaTableWriter;
use modelardb_types::types::CloudCredentials;

/// Command line arguments for the ModelarDB bulk loader.
#[derive(Parser)]
#[command(
    about = "ModelarDB bulk loader",
    long_about = "ModelarDB bulk loader. Imports data from Apache Parquet files into a ModelarDB \
    data folder, or exports data from a ModelarDB data folder to Apache Parquet files."
)]
struct BulkLoaderArgs {
    #[command(subcommand)]
    command: Command,
}

/// The bulk loader operations that can be performed.
#[derive(Subcommand)]
enum Command {
    /// Import data from Apache Parquet files into a table in a ModelarDB data folder.
    Import {
        /// Path to the folder containing the Apache Parquet files to import.
        parquet_folder: String,

        /// Path or URL to the ModelarDB data folder to import data into.
        data_folder: String,

        /// Name of the existing table to import data into.
        table_name: String,

        /// One or more SQL statements to execute with Apache DataFusion before importing. They
        /// cannot create or drop tables in the data folder.
        #[arg(long, num_args = 1..)]
        pre_sql: Vec<String>,

        /// One or more SQL statements to execute with Apache DataFusion after a successful import.
        /// They cannot create or drop tables in the data folder.
        #[arg(long, num_args = 1..)]
        post_sql: Vec<String>,

        /// Credentials for connecting to cloud storage if the data folder is in the cloud.
        #[command(flatten)]
        credentials: CloudCredentials,
    },
    /// Export data from a table in a ModelarDB data folder to Apache Parquet files.
    Export {
        /// Path or URL to the ModelarDB data folder to export data from.
        data_folder: String,

        /// Path to the folder to write the exported Apache Parquet files to.
        parquet_folder: String,

        /// Name of the table to export data from.
        table_name: String,

        /// One or more SQL statements to execute with Apache DataFusion before exporting. They
        /// cannot create or drop tables in the data folder.
        #[arg(long, num_args = 1..)]
        pre_sql: Vec<String>,

        /// One or more columns to partition the exported Apache Parquet files by.
        #[arg(long, num_args = 1..)]
        partition_by: Vec<String>,

        /// One or more SQL statements to execute with Apache DataFusion after a successful export.
        /// They cannot create or drop tables in the data folder.
        #[arg(long, num_args = 1..)]
        post_sql: Vec<String>,

        /// Credentials for connecting to cloud storage if the data folder is in the cloud.
        #[command(flatten)]
        credentials: CloudCredentials,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = BulkLoaderArgs::parse();

    match args.command {
        Command::Import {
            parquet_folder,
            data_folder,
            table_name,
            pre_sql,
            post_sql,
            credentials,
        } => {
            import(
                &parquet_folder,
                &data_folder,
                &table_name,
                &pre_sql,
                &post_sql,
                &credentials,
            )
            .await
        }
        Command::Export {
            data_folder,
            parquet_folder,
            table_name,
            pre_sql,
            partition_by,
            post_sql,
            credentials,
        } => {
            export(
                &data_folder,
                &parquet_folder,
                &table_name,
                &pre_sql,
                &post_sql,
                partition_by,
                &credentials,
            )
            .await
        }
    }
}

/// Import data from `input_path` to the table with `table_name` in `output_path` in a single commit
/// after applying the error bounds of the table to it. `pre_sql` is executed in the [`DataFolder`]
/// at `output_path` before the importing starts, and `post_sql` is executed after it has finished
/// successfully. If the table does not exist, data cannot be read, the data does not match the
/// schema of the table, or the data cannot be written, nothing is committed and a
/// [`ModelarDbEmbeddedError`] is returned.
async fn import(
    input_path: &str,
    output_path: &str,
    table_name: &str,
    pre_sql: &[String],
    post_sql: &[String],
    credentials: &CloudCredentials,
) -> Result<()> {
    // Create an ExecutionPlan that reads all Apache Parquet files in the input path.
    let input_stream = input_stream(input_path).await?;

    // Open DataFolder to write each of the Apache Parquet files to table_name to.
    let mut data_folder = create_data_folder(output_path, credentials).await?;

    // Ensure the operations that will be performed is as the user expects.
    println!(
        "Import\n- Pre-SQL: {}\n- Read From: {input_path}\n- Write To: {table_name} In {output_path}\n- Post-SQL: {}",
        pre_sql.join("; "),
        post_sql.join("; ")
    );

    if !ask_user_for_confirmation_to_start()? {
        return Ok(());
    }

    for sql in pre_sql {
        data_folder.read(sql).await?;
    }

    let table_metadata = data_folder
        .table_metadata_for_registered_table(table_name)
        .await
        .ok_or_else(|| {
            ModelarDbEmbeddedError::InvalidArgument(format!(
                "Table with name '{table_name}' does not exist."
            ))
        })?;

    let delta_table_writer = data_folder.table_writer(table_name).await?;
    write_stream_and_commit(delta_table_writer, input_stream, |record_batch| {
        let record_batch = cast_record_batch(record_batch)?;
        let record_batch = record_batch_with_schema(record_batch, &table_metadata.stored_schema)?;
        modelardb_compression::apply_error_bounds(&table_metadata, record_batch)
            .map_err(|error| error.into())
    })
    .await?;

    for sql in post_sql {
        data_folder.read(sql).await?;
    }

    Ok(())
}

/// Returns a [`RecordBatchStream`] that produces the data in `input_path` as
/// [`RecordBatches`](RecordBatch). If [`ObjectStore`] cannot be created, the tables partitioning
/// columns cannot be read, or the [`RecordBatchStream`] cannot be created, a
/// [`ModelarDbEmbeddedError`] is returned.
async fn input_stream(input_path: &str) -> Result<Pin<Box<dyn RecordBatchStream>>> {
    let session_context = SessionContext::new();

    let input_object_store = LocalFileSystem::new_with_prefix(input_path)?;
    let table_partitioning_cols = table_partitioning_cols(&input_object_store).await?;
    let listing_options = ListingOptions::new(Arc::new(ParquetFormat::new()))
        .with_table_partition_cols(table_partitioning_cols);

    session_context
        .register_listing_table("table_name", input_path, listing_options, None, None)
        .await
        .unwrap();

    let input_data_frame = session_context.sql("SELECT * FROM table_name").await?;
    let input_stream = input_data_frame.execute_stream().await?;

    Ok(input_stream)
}

/// Returns the columns the Apache Parquet files in `object_store` are partitioned by from the file
/// paths. If the files in the folder cannot be listed or the file signature cannot be read from a
/// potential Apache Parquet, a [`ModelarDbEmbeddedError`] is returned.
async fn table_partitioning_cols(
    object_store: &dyn ObjectStore,
) -> Result<Vec<(String, DataType)>> {
    let mut file_stream = object_store.list(None);

    while let Some(maybe_object_meta) = file_stream.next().await {
        let object_meta = maybe_object_meta?;

        if has_apache_parquet_signature(object_store, &object_meta.location).await? {
            let mut table_partition_cols = vec![];
            for part in object_meta.location.parts() {
                let part_str = part.as_ref();
                if part_str.contains("=") && !part_str.ends_with(".parquet") {
                    let (column_name, _column_value) = part_str
                        .split_once("=")
                        .expect("part_str should contain an equal sign.");

                    table_partition_cols.push((column_name.to_owned(), DataType::Utf8View));
                }
            }
            return Ok(table_partition_cols);
        }
    }

    Ok(vec![])
}

/// Read the first four bytes of the file at `path` in `object_store` and returns:
/// * [`true`] if the file can be read and has the signature of an Apache Parquet file.
/// * [`false`] if the file can be read and does not have the signature of an Apache Parquet file.
/// * [`ModelarDbEmbeddedError`] if an error occurs.
async fn has_apache_parquet_signature(object_store: &dyn ObjectStore, path: &Path) -> Result<bool> {
    object_store
        .get_range(path, 0..4)
        .await
        .map(|magic_bytes| magic_bytes == "PAR1")
        .map_err(ModelarDbEmbeddedError::ObjectStore)
}

/// Cast the schema of `record_batch` to be compatible with [`deltalake`] if it can be done
/// losslessly, otherwise [`ModelarDbEmbeddedError`] is returned.
fn cast_record_batch(record_batch: RecordBatch) -> Result<RecordBatch> {
    let schema = record_batch.schema();
    let columns = record_batch.columns();

    let mut cast_fields = Vec::with_capacity(schema.fields.len());
    let mut cast_columns = Vec::with_capacity(columns.len());

    for (index, field) in schema.fields.iter().enumerate() {
        let column = &columns[index];

        let (field, column) = match field.data_type() {
            // No cast is required for Microsecond and casting Nanosecond would be lossy.
            DataType::Timestamp(TimeUnit::Second, time_zone)
            | DataType::Timestamp(TimeUnit::Millisecond, time_zone) => {
                let data_type = DataType::Timestamp(TimeUnit::Microsecond, time_zone.clone());
                let column = kernels::cast(column, &data_type)?;
                let field = Field::new(field.name(), data_type, field.is_nullable());
                (Arc::new(field), column)
            }
            DataType::Float16 => {
                let data_type = DataType::Float32;
                let column = kernels::cast(column, &data_type)?;
                let field = Field::new(field.name(), data_type, field.is_nullable());
                (Arc::new(field), column)
            }
            _ => (field.clone(), column.clone()),
        };

        cast_fields.push(field);
        cast_columns.push(column);
    }

    let cast_schema = Arc::new(Schema::new(cast_fields));
    RecordBatch::try_new(cast_schema, cast_columns).map_err(|error| error.into())
}

/// Return a [`RecordBatch`] with `schema` and the columns in `record_batch` with the same names.
/// The columns are matched by name since their order and nullability in the Apache Parquet files
/// can differ from the table, e.g., partition columns are read last and are not nullable. If
/// `record_batch` does not contain exactly the columns in `schema` with the same types,
/// [`ModelarDbEmbeddedError`] is returned.
fn record_batch_with_schema(record_batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    if record_batch.num_columns() != schema.fields().len() {
        return Err(ModelarDbEmbeddedError::InvalidArgument(format!(
            "The data has {} columns but the table stores {} columns.",
            record_batch.num_columns(),
            schema.fields().len()
        )));
    }

    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            record_batch
                .column_by_name(field.name())
                .cloned()
                .ok_or_else(|| {
                    ModelarDbEmbeddedError::InvalidArgument(format!(
                        "The data does not contain the column '{}'.",
                        field.name()
                    ))
                })
        })
        .collect::<Result<Vec<ArrayRef>>>()?;

    RecordBatch::try_new(schema.clone(), columns).map_err(|error| error.into())
}

/// Export data from the table with `table_name` in `input_path` to `output_path` with the data
/// partitioned by columns in `partition_by`. `pre_sql` is executed in the [`DataFolder`] at
/// `input_path` before the exporting starts, and `post_sql` is executed after it has finished
/// successfully. If data cannot be read from the table, or the data cannot be written, a
/// [`ModelarDbEmbeddedError`] is returned.
async fn export(
    input_path: &str,
    output_path: &str,
    table_name: &str,
    pre_sql: &[String],
    post_sql: &[String],
    partition_by: Vec<String>,
    credentials: &CloudCredentials,
) -> Result<()> {
    // Open DataFolder to read from and ensure the table exists.
    let mut data_folder = create_data_folder(input_path, credentials).await?;

    // Ensure the operations that will be performed is as the user expects.
    println!(
        "Export\n- Pre-SQL: {}\n- Read From: {table_name} In {input_path}\n- Write To: {output_path}\n- With Partition By: {}\n- Post-SQL: {}",
        pre_sql.join("; "),
        partition_by.join(", "),
        post_sql.join("; ")
    );

    if !ask_user_for_confirmation_to_start()? {
        return Ok(());
    }

    for sql in pre_sql {
        data_folder.read(sql).await?;
    }

    // Create Delta Lake table at output_path.
    let schema = data_folder.schema(table_name).await?;
    let columns: Vec<StructField> = schema
        .fields()
        .iter()
        .map(|field| {
            let field: &Field = field;
            let struct_field: StructField = field
                .try_into_kernel()
                .expect("An infallible error should never occur.");
            struct_field
        })
        .collect();

    let delta_table = CreateBuilder::new()
        .with_table_name(table_name)
        .with_location(output_path)
        .with_columns(columns)
        .with_partition_columns(&partition_by)
        .await?;

    // Export data to the table in batches.
    let sql = format!("SELECT * FROM {table_name}");
    let record_batch_stream = data_folder.read(&sql).await?;

    let delta_table_writer = DeltaTableWriter::try_new(delta_table).await?;
    write_stream_and_commit(delta_table_writer, record_batch_stream, Ok).await?;

    for sql in post_sql {
        data_folder.read(sql).await?;
    }

    Ok(())
}

/// Write each [`RecordBatch`] in `record_batch_stream` with `delta_table_writer` after converting
/// it with `convert` and then commit them. If a [`RecordBatch`] cannot be read, converted, or
/// written, the writes are rolled back and a [`ModelarDbEmbeddedError`] is returned.
async fn write_stream_and_commit(
    mut delta_table_writer: DeltaTableWriter,
    mut record_batch_stream: impl Stream<Item = DataFusionResult<RecordBatch>> + Unpin,
    convert: impl Fn(RecordBatch) -> Result<RecordBatch>,
) -> Result<()> {
    while let Some(maybe_record_batch) = record_batch_stream.next().await {
        let maybe_written: Result<()> = async {
            let record_batch = convert(maybe_record_batch?)?;
            delta_table_writer.write(&record_batch).await?;
            Ok(())
        }
        .await;

        if let Err(error) = maybe_written {
            delta_table_writer.rollback().await?;
            return Err(error);
        }
    }

    delta_table_writer.commit().await?;

    Ok(())
}

/// Returns a [`DataFolder`] for `data_folder_path` with its tables registered, using `credentials`
/// to authenticate with cloud storage providers. If the required credentials for S3 or Azure are
/// not provided, the [`DataFolder`] cannot access `data_folder_path`, or the tables cannot be
/// registered, a [`ModelarDbEmbeddedError`] is returned.
async fn create_data_folder(
    data_folder_path: &str,
    credentials: &CloudCredentials,
) -> Result<DataFolder> {
    let data_folder = match data_folder_path.split_once("://") {
        Some(("s3", _)) | Some(("azureblobstorage", _)) => {
            DataFolder::open_remote_url(data_folder_path, credentials).await?
        }
        _ => DataFolder::open_local_url(data_folder_path).await?,
    };

    data_folder
        .register_tables(Arc::new(DataFolderDataSink::new()))
        .await?;

    Ok(data_folder)
}

/// Asks the user for permission to start and return [`true`] if the user agrees and [`false`] if
/// they do not. If the user's permission cannot be read, return [`ModelarDbEmbeddedError`].
fn ask_user_for_confirmation_to_start() -> Result<bool> {
    let mut user_input = String::new();
    loop {
        user_input.clear();
        print!("Press y/Y+Enter to start or n/N+Enter to quit> ");
        io::stdout()
            .flush()
            .map_err(|error| ModelarDbEmbeddedError::InvalidArgument(error.to_string()))?;
        io::stdin()
            .read_line(&mut user_input)
            .map_err(|error| ModelarDbEmbeddedError::InvalidArgument(error.to_string()))?;

        match user_input.trim() {
            "y" | "Y" => return Ok(true),
            "n" | "N" => return Ok(false),
            _ => (),
        }
    }
}
