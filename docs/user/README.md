# ModelarDB Installation and Usage

This document describes how to set up and use ModelarDB. Installation instructions are provided for Linux, macOS,
FreeBSD, and Windows. To support running ModelarDB in a containerized environment, instructions for setting up a Docker
environment are also provided. Once installed, using ModelarDB is consistent across all platforms.

## Installation from Builds

Builds for `aarch64 macOS`, `x86_64 Windows`, and `x86_64 Linux` are created for each commit to the `main` branch using
GitHub Actions. As these builds are created for each commit, they are not considered stable release builds. Also, since
they are built using GitHub Actions, they are only available for 90 days, as this is GitHub's maximum artifact retention
period for public repositories. The latest builds can be found in the
[Artifacts window for the latest Workflow that completed successfully](https://github.com/ModelarData/ModelarDB-RS/actions/workflows/build-lint-test-and-upload.yml?query=branch%3Amain).

## Installation from Source

### Linux

The following commands are for Ubuntu Server. However, equivalent commands should work for other Linux distributions.

1. Install [build-essential](https://packages.ubuntu.com/jammy/build-essential): `sudo apt install build-essential`

### macOS

1. Install the Xcode Command Line Developer Tools: `xcode-select --install`

### FreeBSD

1. Install [cURL](https://curl.se/) as the _root_ user: `pkg install curl`

### Windows

1. Install the latest versions of the Microsoft Visual C++ Prerequisites for Rust:
   - Microsoft Visual C++ Prerequisites for Rust: see [The rustup
     book](https://rust-lang.github.io/rustup/installation/windows-msvc.html).

### All

2. Install the latest stable [Rust Toolchain](https://rustup.rs/).
3. Clone the repository: `git clone https://github.com/ModelarData/ModelarDB-RS`
4. Build, test, and run the system using Cargo:
   - Debug Build: `cargo build`
   - Release Build: `cargo build --release`
   - Run Tests: `cargo test`
   - Run DBMS Server: `cargo run --bin modelardbd edge path_to_local_data_folder`
   - Run Client: `cargo run --bin modelardb [options] [query_file]`
5. Move `modelardbd`, `modelardb`, and `modelardbb` from the `target` directory to any directory.
6. Install and test the Python bindings for `modelardb_embedded` using Python:
   - Install: `python3 -m pip install .`
   - Run Tests: `python3 -m unittest`

## Usage

ModelarDB consists of three binaries and a library with bindings: `modelardbd` is a DBMS server that manages data and
executes SQL queries, `modelardb` is a command-line client for connecting to a `modelardbd` instance and executing
commands and SQL queries, `modelardbb` is a command-line bulk loader that operates without `modelardbd` as it reads
from and writes to `modelardbd`'s data folder directly, and `modelardb_embedded` is an embeddable library for executing
queries against and writing to `modelardbd` or its data folder directly. `modelardbd` uses local storage on the edge
and an Amazon S3-compatible or Azure Blob Storage object store in the cloud. `modelardbd` can be deployed alone or
together with other instances of `modelardbd` in a cluster architecture, depending on the use case.

`modelardbd` can be deployed on a single node to manage data in a local folder. `modelardbd` can also be deployed in a
distributed configuration across edge and cloud. In this configuration, the shared remote object store is responsible
for keeping the database schema consistent across all `modelardbd` instances in the cluster. While the `modelardbd`
instances on the edge and in cloud provide the same functionality, the primary purpose of the instances on the edge is
to collect data and transfer it to an object store in the cloud while the primary purpose of the instances in the cloud
is to execute queries on the data in the object store.

Thus, when `modelardbd` is deployed in edge mode, it executes queries against local storage for low latency queries on
the latest data and when it is deployed in cloud mode, it executes queries against the object store for efficient
analytics on all the data transferred to the cloud. `modelardbd` implements the [Apache Arrow Flight
protocol](https://arrow.apache.org/docs/format/Flight.html#downloading-data) for looking up the `modelardbd` instance in
the cloud to use for executing each query, thus providing a workload-balanced interface for querying the data
in the object store using the `modelardbd` instances in the cloud.

### Start Server

There are three options available when starting `modelardbd` depending on the desired deployment use case. Each option
has different requirements and supports different features.

1. Start `modelardbd` in edge mode using only local storage - This is a simple and easy-to-use single-node deployment
   for use cases where a redundant object store is not required, e.g., when testing or experimenting. In edge mode
   without an object store, data is ingested to and queried from local storage. Thus, `modelardbd` instances in this
   configuration do not support transferring ingested data to an object store and do not support querying data from the
   object store. To run `modelardbd` in edge mode using only local storage, simply pass the path to the local folder
   `modelardbd` should use as its data folder:

   ```shell
   modelardbd edge path_to_local_data_folder
   ```

2. Start `modelardbd` in edge mode in a cluster - An Amazon S3-compatible or Azure Blob Storage object store is
   required to start `modelardbd` in a cluster. This configuration supports ingesting data to a local folder on the
   edge, querying the data in the local folder on the edge, and transferring data in the local data folder to the
   object store.
3. Start `modelardbd` in cloud mode in a cluster - As above, an Amazon S3-compatible or Azure Blob Storage object store
   is required. This configuration supports ingesting data to a local folder in the cloud, transferring data in the
   local data folder to the object store, and querying the data in the object store in the cloud.

The following flags (or the corresponding environment variables) must be provided if an Amazon S3-compatible object
store is used:

```shell
--aws-endpoint / AWS_ENDPOINT
--aws-access-key-id / AWS_ACCESS_KEY_ID
--aws-secret-access-key / AWS_SECRET_ACCESS_KEY
```

For example, to use a local instance of [Silo](https://github.com/pgsty/silo), a maintained fork of MinIO, assuming the
access key id `KURo1eQeMhDeVsrz` and the secret access key `sp7TDyD2ZruJ0VdFHmkacT1Y90PVPF7p` have been created through
Silo's command line tool or web interface, set the environment variables as follows:

```shell
AWS_ENDPOINT="http://127.0.0.1:9000"
AWS_ACCESS_KEY_ID="KURo1eQeMhDeVsrz"
AWS_SECRET_ACCESS_KEY="sp7TDyD2ZruJ0VdFHmkacT1Y90PVPF7p"
```

Then, assuming a bucket named `wind-turbine` has been created through Silo's command line tool or web interface,
`modelardbd` can be started in edge mode with transfer of the ingested data to the object store using the
following command:

```shell
modelardbd edge path_to_local_data_folder s3://wind-turbine
```

`modelardbd` also supports using [Azure Blob Storage](https://azure.microsoft.com/en-us/products/storage/blobs/)
for the remote object store. To use Azure Blob Storage, provide the following flags or the corresponding environment
variables:

```shell
--azure-storage-account-name / AZURE_STORAGE_ACCOUNT_NAME
--azure-storage-access-key / AZURE_STORAGE_ACCESS_KEY
```

Then, assuming a container named `wind-turbine` has been created, `modelardbd` can be started with the following
command:

```shell
modelardbd edge path_to_local_data_folder azureblobstorage://wind-turbine
```

To run `modelardbd` in cloud mode simply replace `edge` with `cloud` as shown below. Be aware that when running in cloud
mode the `modelardbd` instance will execute queries against the object store and not against local storage.

```shell
modelardbd cloud path_to_local_data_folder s3://wind-turbine
```

Note that `modelardbd` uses `127.0.0.1` and `9999` as the default host and port. Both can be changed using flags or the
corresponding environment variables:

```shell
modelardbd --port 8889 edge path_to_local_data_folder
modelardbd --host 0.0.0.0 edge path_to_local_data_folder
# Or equivalently via environment variables:
MODELARDBD_PORT=8889 modelardbd edge path_to_local_data_folder
MODELARDBD_HOST=0.0.0.0 modelardbd edge path_to_local_data_folder
```

### Ingest Data

Before data can be ingested into `modelardbd`, tables must be created with `CREATE TABLE` statements. A table can have
columns of any type supported by Apache DataFusion, and its data is stored in Apache Parquet files managed by Delta
Lake. By default, all values are stored losslessly. For columns of type `REAL`, an error bound can be specified to
enable lossy compression with a per-value error bound. The error bound can be absolute or relative, e.g.,
`REAL ERROR BOUND 1.0` creates a column with an absolute per-value error bound that allows each value to deviate by at
most 1.0 while `REAL ERROR BOUND 1.0%` creates a column with a relative per-value error bound that allows each value to
deviate by at most 1.0%. Error bounds are only supported for `REAL` columns, so columns of type `DOUBLE` are always
stored losslessly. If the values in a column can be computed from other columns, they do not need to be stored.
Instead, if a column is defined using the syntax `AS (expression)`, e.g., `REAL AS (column_one + column_two)`, the
values of the column are computed from the stored columns when the table is queried. As these generated columns do not
store any data, an error bound cannot be specified for them.

As `CREATE TABLE` is just a SQL statement, tables can be created using `modelardb` or programmatically using Apache
Arrow Flight. For example, a table storing a simple multivariate time series with weather data collected at different
wind turbines can be created with the following statement.

```sql
CREATE TABLE wind_turbine(timestamp TIMESTAMP, wind_turbine TEXT, wind_direction REAL, wind_speed REAL ERROR BOUND 1.0%)
```

The following example shows how to create the same table in Python using Apache Arrow Flight.

```python
from pyarrow import flight

flight_client = flight.FlightClient("grpc://127.0.0.1:9999")

sql = "CREATE TABLE wind_turbine(timestamp TIMESTAMP, wind_turbine TEXT, wind_direction REAL, wind_speed REAL ERROR BOUND 1.0%)"
ticket = flight.Ticket(sql)
result = flight_client.do_get(ticket)

print(list(result))
```

When running a cluster of `modelardbd` instances, any instance in the cluster can be used to create tables. The
process for creating a table in a cluster is the same as when creating the table directly on a single `modelardbd`
instance, as shown above. When the table is created through `modelardbd` in a cluster, the table is automatically
created in all peer `modelardbd` instances.

After creating a table, data can be ingested into `modelardbd` with `INSERT` in `modelardb`. If a table has generated
columns, the `INSERT` statement must list the other columns, since the values of the generated columns are computed by
`modelardbd`. For example, data can be inserted into a table with a generated column as follows.

```sql
CREATE TABLE wind_turbine_power(timestamp TIMESTAMP, wind_turbine TEXT, wind_speed REAL, power REAL AS (wind_speed * wind_speed))
INSERT INTO wind_turbine_power (timestamp, wind_turbine, wind_speed) VALUES ('2020-01-01 00:00:00', '1026', 4.0)
```

As parsing `INSERT` statements adds significant overhead, binary data can also be ingested programmatically using
Apache Arrow Flight. The data must contain the columns in the table that are not generated, in the same order and with
the same types as in the table. For example, this Python example ingests three data points into the table
`wind_turbine`.

```python
import pyarrow
from pyarrow import flight

# Read the data into a PyArrow table.
timestamp = pyarrow.array([100, 200, 300], pyarrow.timestamp("us"))
wind_turbine = pyarrow.array(["1026", "1026", "1026"], pyarrow.string_view())
wind_direction = pyarrow.array([300.0, 300.0, 300.0], pyarrow.float32())
wind_speed = pyarrow.array([4.0, 4.0, 4.0], pyarrow.float32())
names = ["timestamp", "wind_turbine", "wind_direction", "wind_speed"]
table = pyarrow.Table.from_arrays([timestamp, wind_turbine, wind_direction, wind_speed], names=names)

# Push the table to modelardbd's Apache Arrow Flight do_put() endpoint.
flight_client = flight.FlightClient("grpc://127.0.0.1:9999")
upload_descriptor = flight.FlightDescriptor.for_path("wind_turbine")
writer, _ = flight_client.do_put(upload_descriptor, table.schema)
writer.write(table)
writer.close()
```

While this example simply ingests three data points from memory, it is simple to extend such that it reads from other
data sources. For example, 
[this Python script](https://github.com/ModelarData/Utilities/blob/main/Apache-Parquet-Loader/main.py) makes it simple 
to bulk load time series from Apache Parquet files with the same schema by reading the Apache Parquet files, creating a 
table that matches their schema if it does not exist, and transferring the data in the Apache Parquet files to 
`modelardbd` using Apache Arrow Flight.

Time series can also be ingested into `modelardbd` using
[Telegraf](https://www.influxdata.com/time-series-platform/telegraf/) with the [Apache Arrow Flight output
plugin](https://github.com/ModelarData/Telegraf-Output-Apache-Arrow-Flight). By using Telegraf, data points can be
efficiently streamed into `modelardbd` from a large [collection of data
sources](https://www.influxdata.com/time-series-platform/telegraf/telegraf-input-plugin/) such as
[MQTT](https://mqtt.org/) and [OPC-UA](https://opcfoundation.org/about/opc-technologies/opc-ua/).

Ingested data is first kept in memory in a buffer for each table. A table's buffer is written to the table when it
reaches the size set by `--buffer-size-threshold`, when the memory set by `--ingested-reserved-memory` is full, when the
data is flushed, or when `modelardbd` is shut down. If the write-ahead log is enabled, ingested data is also written
to it before it is buffered, so the data in the buffers is not lost if `modelardbd` crashes. Queries currently only
return the data that has been written to the tables and not the data that is still in the buffers. This applies to
data ingested with both `INSERT` and Apache Arrow Flight. To query data right after it has been ingested, flush it
first using `\f` in `modelardb` or the `FlushMemory` action in Apache Arrow Flight.

It should be noted that the ingested data is only transferred to the remote object store when `modelardbd` is deployed
in edge mode in a cluster or in cloud mode in a cluster. When `modelardbd` is deployed in edge mode without a cluster,
the ingested data is only stored in local storage.

When writing rows, `modelardbd` behaves like any other RDBMS writing to a table without a primary key or unique
constraint. Every row that is written is stored, whether it is written with `INSERT` or Apache Arrow Flight. Thus, if
multiple identical rows are written to a table, all of them are stored and returned by queries, just like any other
RDBMS.

### Bulk Load Data

`modelardbb` imports data from Apache Parquet files into an existing table in a data folder and exports data from a
table in a data folder to Apache Parquet files. As `modelardbb` reads from and writes to the data folder directly,
`modelardbd` does not need to be running.

```shell
modelardbb import path_to_parquet_folder path_to_local_data_folder wind_turbine
modelardbb export path_to_local_data_folder path_to_parquet_folder wind_turbine
```

The Apache Parquet files must contain the columns in the table that are not generated, with the same names and types as
in the table. Timestamps in seconds or milliseconds are cast to microseconds and `Float16` values are cast to `Float32`,
but other types are not cast. Thus, `Float64` values can only be imported into `DOUBLE` columns. To import them into a
`REAL` column, e.g., to use an error bound, convert them to `Float32` first. Only the data that `modelardbd` has written
to its tables is exported, not the data it still has in memory. When `modelardbb` is used with the data folder of a
running `modelardbd` instance, the same rules apply as for `modelardb_embedded` described below.

### Execute Queries

ModelarDB includes a command-line client in the form of `modelardb`. To interactively execute SQL statements against a
local instance of `modelardbd` through a REPL, simply run `modelardb`:

```shell
modelardb
```

Be aware that the REPL currently does not support splitting SQL statements over multiple lines, thus SQL statements do
not need to end with a `;`. In addition to error bounds in `CREATE TABLE`, ModelarDB also extends SQL with an `INCLUDE`
clause with the format `INCLUDE address[, address]*`. When this clause is prepended to a `SELECT` statement, a
`modelardbd` instance executes the `SELECT` statement on the data it manages and forwards the statement to `modelardbd`
instances at the provided addresses. Afterwards, the `modelardbd` instance that initially received the query, unions
the result from all `modelardbd` instances and returns it to the client. As an example, this can be used to execute a
`SELECT` statement on both the data in the cloud and a specific edge node. Although, be aware that this does not make
the edge node transfer the data it manages to the cloud, only the result of the query.

In addition to SQL statements, the REPL supports the following commands:

- `\d table_name` - Print the schema of the table with `table_name`.
- `\dt` - Print the name of all the tables.
- `\dc` - Print the configuration of the node.
- `\dn` - Print the nodes in the cluster.
- `\dm` - Print the resource usage metrics of the node.
- `\sc setting [value]` - Set `setting` to `value`, or unset `setting` if `value` is omitted.
- `\f` - Flush data in memory to disk.
- `\F` - Flush data in memory and on disk to an object store.
- `\h` - Print documentation for all supported commands.
- `\k` - Flush data to disk, kill the node, and quit `modelardb`.
- `\q` - Quit `modelardb`.

```text
ModelarDB> \dt
wind_turbine
ModelarDB> \d wind_turbine
timestamp: Timestamp(µs)
wind_turbine: Utf8View
wind_direction: Float32
wind_speed: Float32, Error Bound 1%
ModelarDB> SELECT * FROM wind_turbine LIMIT 5
+-------------------------+--------------+----------------+------------+
| timestamp               | wind_turbine | wind_direction | wind_speed |
+-------------------------+--------------+----------------+------------+
| 2020-01-01T00:00:00.000 | KL3773       | 12.195049      | 4.7987617  |
| 2020-01-01T00:00:00.100 | KL3773       | 10.183235      | 4.7562086  |
| 2020-01-01T00:00:00.200 | KL3773       | 9.4519857      | 4.7384476  |
| 2020-01-01T00:00:00.300 | KL3773       | 9.8607325      | 4.7108905  |
| 2020-01-01T00:00:00.400 | KL3773       | 10.083183      | 4.6879335  |
+-------------------------+--------------+----------------+------------+
ModelarDB>
```

If `modelardbd` is not running on the same host, the host `modelardb` should connect to must be specified.
`modelardbd`'s Apache Arrow Flight interface accepts requests on port `9999` by default, so it is generally not
necessary to specify a port:

```shell
modelardb --host 10.0.0.37
```

If `modelardbd` is running on a non-default port, the port number must be passed to the client:

```shell
modelardb --host 10.0.0.37 --port 9998
```

`modelardb` can also execute SQL statements from a file passed as a command-line argument:

```shell
modelardb --host 10.0.0.37 path_to_file_with_sql_statements.sql
```

`modelardbd` can also be queried programmatically [from many different programming
languages](https://arrow.apache.org/docs/index.html) using Apache Arrow Flight. The following Python example shows how
to execute a simple SQL query against `modelardbd` and process the resulting stream of data points using
[`pyarrow`](https://pypi.org/project/pyarrow/) and [`pandas`](https://pypi.org/project/pandas/). A PEP 249 compatible
connector is also available for Python in the form of [PyModelarDB](https://github.com/ModelarData/PyModelarDB).

```python
from pyarrow import flight

flight_client = flight.FlightClient("grpc://127.0.0.1:9999")
ticket = flight.Ticket("SELECT * FROM wind_turbine LIMIT 10")
flight_stream_reader = flight_client.do_get(ticket)

for flight_stream_chunk in flight_stream_reader:
    record_batch = flight_stream_chunk.data
    pandas_data_frame = record_batch.to_pandas()
    print(pandas_data_frame)
```

When running a cluster of `modelardbd` instances, it is recommended to use the
[Apache Arrow Flight protocol](https://arrow.apache.org/docs/format/Flight.html#downloading-data) to query the data in
the remote object store. This means that a request is made to the `get_flight_info()` endpoint first to determine which
`modelardbd` cloud instance in the cluster should be queried. The workload of the queries sent to this endpoint is
balanced across all `modelardbd` cloud instances and at least one `modelardbd` cloud instance must be running for the
endpoint to accept queries. The following Python example shows how to execute a simple workload-balanced SQL query
using a `modelardbd` instance and how to process the resulting stream of data points using
[`pyarrow`](https://pypi.org/project/pyarrow/) and [`pandas`](https://pypi.org/project/pandas/). It should be noted that
the endpoint is only responsible for workload balancing and that the query is sent directly to the `modelardbd` cloud
instance chosen by the endpoint which then sends the result set directly back to the client.

```python
from pyarrow import flight

modelardbd_client = flight.FlightClient("grpc://127.0.0.1:9999")
query_descriptor = flight.FlightDescriptor.for_command("SELECT * FROM wind_turbine LIMIT 10")
flight_info = modelardbd_client.get_flight_info(query_descriptor)

endpoint = flight_info.endpoints[0]
cloud_node_url = endpoint.locations[0]

cloud_client = flight.FlightClient(cloud_node_url)
flight_stream_reader = cloud_client.do_get(endpoint.ticket)

for flight_stream_chunk in flight_stream_reader:
    record_batch = flight_stream_chunk.data
    pandas_data_frame = record_batch.to_pandas()
    print(pandas_data_frame)
```

### Embed Library

ModelarDB includes an embeddable library in the form of `modelardb_embedded`. It allows programming languages to execute
queries against or write to `modelardbd` or a data folder directly. A C-API allows other programming languages than
Rust to also use `modelardb_embedded`. The location where queries and writes are executed is specified using the set of
`open_*()` methods and the `connect()` method. The other methods in `modelardb_embedded` work for both local disk,
object store, and `modelardbd` with a few exceptions. Thus, a program can be developed against a small data set in a
local data folder and then scaled by switching to `modelardbd`.

```python
import modelardb

# Execute queries and write to a data folder on a local disk.
local_data_folder = modelardb.open_local(data_folder_path)

# Execute queries and write to a data folder in a S3-compatible object store.
remote_data_folder = modelardb.open_s3(endpoint, bucket_name, access_key_id, secret_access_key)

# Execute queries and write to a data folder in Microsoft Azure Blob Storage.
remote_data_folder = modelardb.open_azure(account_name, access_key, container_name)

# Execute queries and write to a `modelardbd` instance.
modelardb_node = modelardb.connect(url)
```

Tables are created with `create()`, which takes the schema of the table and optionally error bounds for its `float32`
columns and SQL expressions for its generated columns, e.g., `generated_columns={"power": "wind_speed * wind_speed"}`.
Data is written with `write()` and must contain the columns in the table that are not generated, with the same types
as returned by `schema()`, e.g., `pyarrow.string_view()` for text. Data is read with `read()`. The following example
creates the table `wind_turbine` from above in a local data folder, writes three data points to it, and reads them.

```python
import pyarrow
import modelardb
from modelardb import RelativeErrorBound

data_folder = modelardb.open_local(data_folder_path)

schema = pyarrow.schema([
    ("timestamp", pyarrow.timestamp("us")),
    ("wind_turbine", pyarrow.string_view()),
    ("wind_direction", pyarrow.float32()),
    ("wind_speed", pyarrow.float32()),
])
data_folder.create("wind_turbine", schema, error_bounds={"wind_speed": RelativeErrorBound(1.0)})

batch = pyarrow.RecordBatch.from_arrays(
    [
        pyarrow.array([100, 200, 300], pyarrow.timestamp("us")),
        pyarrow.array(["1026", "1026", "1026"], pyarrow.string_view()),
        pyarrow.array([300.0, 300.0, 300.0], pyarrow.float32()),
        pyarrow.array([4.0, 4.0, 4.0], pyarrow.float32()),
    ],
    schema=schema,
)
data_folder.write("wind_turbine", batch)

print(data_folder.read("SELECT * FROM wind_turbine"))
```

`copy()` and `move()` write the data to the target table with `write()`, so the error bounds of the target table are
applied to the data again. Thus, data copied or moved from a table with error bounds to another table with error bounds
can deviate from the data that was originally written by more than either error bound.

`modelardb_embedded` can also open the data folder of a running `modelardbd` instance, e.g., to write data to it
directly. However, `modelardbd` does not yet prevent other processes from changing its data folder in ways that
conflict with its own changes. So, only use `write()`, `read()`, `copy()`, `vacuum()`, and `move()` with the data
folder as the target on the data folder of a running `modelardbd` instance. Use `connect()` for everything else, e.g.,
to create, drop, truncate, or optimize tables. Be aware that reading from the data folder only returns the data that
`modelardbd` has written to its tables and not the data it still has in memory. Also, a data folder only knows the
tables that existed when it was opened and the tables created through it, so it must be opened again to use tables
that `modelardbd` created afterward. Finally, when a table is truncated, rows written to it directly by another process
while it is being truncated are not removed.

When running a cluster of `modelardbd` instances, use `connect()` to create and drop tables, so the tables are created
and dropped in all `modelardbd` instances in the cluster. Creating or dropping tables in the cluster's object store with
`open_s3()` or `open_azure()` does not update the `modelardbd` instances.

## ModelarDB configuration

When the server is started for the first time, a configuration file is created in the root of the data folder named
`modelardbd.toml`. If the file is changed manually, the changes are only applied when the server is restarted.

`modelardbd` can be configured before the server is started using command line flags or environment variables. Flags take
precedence over environment variables, which take precedence over the configuration file, which takes precedence over
the built-in defaults. Note that the connection settings `--host` and `--port` are not persisted in the configuration
file. Variables marked with ✓ in the **Updatable** column can also be updated while the server is running using the
`UpdateConfiguration` action without requiring a restart. The update is persisted in the configuration file.

| **CLI Flag**                              | **Environment Variable**                           | **Default** | **Updatable** | **Description**                                                                                                                                                                                                                                   |
|-------------------------------------------|----------------------------------------------------|-------------|---------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `--host`                                  | `MODELARDBD_HOST`                                  | 127.0.0.1   |               | The host address of the `modelardbd` server.                                                                                                                                                                                                      |
| `--port`                                  | `MODELARDBD_PORT`                                  | 9999        |               | The port of the `modelardbd` server.                                                                                                                                                                                                              |
| `--wal-enabled`                           | `MODELARDBD_WAL_ENABLED`                           | true        |               | Whether the write-ahead log is enabled.                                                                                                                                                                                                           |
| `--ingested-reserved-memory`              | `MODELARDBD_INGESTED_RESERVED_MEMORY`              | 10 %        | ✓             | The amount of memory to reserve for storing ingested time series.                                                                                                                                                                                 |
| `--uncompressed-reserved-memory`          | `MODELARDBD_UNCOMPRESSED_RESERVED_MEMORY`          | 10 %        | ✓             | The amount of memory to reserve for storing uncompressed data buffers.                                                                                                                                                                            |
| `--compressed-reserved-memory`            | `MODELARDBD_COMPRESSED_RESERVED_MEMORY`            | 30 %        | ✓             | The amount of memory to reserve for storing compressed data buffers.                                                                                                                                                                              |
| `--transfer-batch-size-in-bytes`          | `MODELARDBD_TRANSFER_BATCH_SIZE`                   | 64 MB       | ✓             | The amount of data that must be collected before transferring a batch to the remote object store.                                                                                                                                                 |
| `--segment-size-threshold-in-bytes`       | `MODELARDBD_SEGMENT_SIZE_THRESHOLD`                | 64 MB       | ✓             | The approximate maximum size of a single WAL segment file before a new one is started. Only updatable when the WAL is enabled.                                                                                                                    |
| `--optimize-target-file-size-in-bytes`    | `MODELARDBD_OPTIMIZE_TARGET_FILE_SIZE`             | 64 MB       | ✓             | The target size of the files produced when automatically compacting a table's storage. Also used as the default when `OPTIMIZE` is run without an explicit `TARGET`.                                                                              |
| `--vacuum-retention-period-in-seconds`    | `MODELARDBD_VACUUM_RETENTION_PERIOD_IN_SECONDS`    | 7 days      | ✓             | The retention period used when automatically vacuuming a table during compaction. Also used as the default when `VACUUM` is run without an explicit `RETAIN`. Note that a very low value can delete files an in-progress query is still scanning. |

## Docker

Two different [Docker](https://docs.docker.com/) environments are included to make it easy to experiment with the
different use cases of ModelarDB. The first environment sets up a single instance of `modelardbd` that only uses local
storage. Data can be ingested into this instance, compressed, and saved to local storage. The compressed data in local
storage can then be queried. The second environment covers the more complex use case of ModelarDB where multiple
instances of `modelardbd` are deployed in a cluster. Two edge nodes and two cloud nodes are set up in the cluster. Data
can be ingested into the edge or cloud nodes, compressed, and transferred to a remote object store. The compressed data
in the remote object store can then be queried through the cloud nodes.

Note that since [Rust](https://www.rust-lang.org/) is a compiled language and a more dynamic ModelarDB configuration
might be needed, it is not recommended to use the [Docker](https://docs.docker.com/) environments during active
development of ModelarDB. They are, however, ideal to use for experimenting with ModelarDB or when developing
software that utilizes ModelarDB. Downloading [Docker Desktop](https://docs.docker.com/desktop/) is recommended to
make maintenance of the created containers easier.

### Single edge deployment

Once [Docker](https://docs.docker.com/) is set up, the single edge deployment can be started by running the following
command from the root of the ModelarDB repository:

```shell
docker-compose -p modelardb-single -f docker-compose-single.yml up
```

Note that `-p modelardb-single` is only used to name the project to make it easier to manage in [Docker
Desktop](https://docs.docker.com/desktop/). Once created, the container can be started and stopped using Docker Desktop
or by using the corresponding commands:

```console
docker-compose -p modelardb-single start
docker-compose -p modelardb-single stop
```

The single edge is running locally on port `9999` and can be accessed using the `modelardb` client or through Apache
Arrow Flight as described above. Tables can be created and data can be ingested, compressed, and saved to local disk.
The compressed data on local disk can then be queried.

### Cluster deployment

Once Docker is set up, the cluster deployment can be started by running the following command from the root of the
ModelarDB repository:

```shell
docker-compose -p modelardb-cluster -f docker-compose-cluster.yml up
```

Note that `-p modelardb-cluster` is only used to name the project to make it easier to manage in Docker Desktop. Once
created, the containers can be started and stopped using Docker Desktop or by using the corresponding commands:

```console
docker-compose -p modelardb-cluster start
docker-compose -p modelardb-cluster stop
```

The cluster deployment sets up a Silo object store and a S3-compatible client is used to initialize the bucket
`modelardb` in the object store. Silo can be administered through its [web interface](http://127.0.0.1:9001). The
default username and password, `minioadmin`, can be used to log in.

The cluster itself consists of two edge nodes and two cloud nodes. The edge nodes can be accessed using
the URLs `grpc://127.0.0.1:9999` and `grpc://127.0.0.1:9998`, and the cloud nodes using the URLs `grpc://127.0.0.1:9997`
and `grpc://127.0.0.1:9996`. Tables can be created and data can be ingested, compressed, and transferred to the object
store through all four nodes. The compressed data in the Silo object store can then be queried through the cloud nodes.
