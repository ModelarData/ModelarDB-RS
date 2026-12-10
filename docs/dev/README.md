# ModelarDB Development

This document describes the structure of the code and general considerations to consider when doing further development.
As such, this document should be used as a guideline when contributing to the repository. Contributions to all aspects
of ModelarDB are highly appreciated and do not need to be in the form of new features or even code. For example,
contributions can be:

- Helping other users.
- Writing documentation.
- Testing features and reporting bugs.
- Writing unit tests and integration tests.
- Fixing bugs in existing functionality.
- Refactoring existing functionality.
- Implementing new functionality.

Any questions or discussions regarding a possible contribution should be posted in the appropriate GitHub issue if one
exists, e.g., the bug report if it is a bugfix, and as a new GitHub issue otherwise.

## Structure

The ModelarDB project consists of the following crates and major components:

- [modelardb_auth](/crates/modelardb_auth) - Library providing types to support authentication and authorization in
  ModelarDB.
    - **Authenticator** - Defines the `Authenticator` trait for validating credentials and authorizing access to
      ModelarDB.
- [modelardb_bulkloader](/crates/modelardb_bulkloader) - ModelarDB's command-line bulk loader in the form of the binary
  `modelardbb`.
- [modelardb_client](/crates/modelardb_client) - ModelarDB's command-line client in the form of the binary `modelardb`.
    - **Error** - Error type used throughout the crate, a single error type is used for simplicity.
    - **Helper** - Enhances the command-line client with autocompletion of keywords and names.
- [modelardb_compression](/crates/modelardb_compression) - Library providing error-bounded lossy compression of values
  and the policy for how data is encoded in Apache Parquet files.
    - **Encoding Policy** - Selects how the columns of a table are encoded and compressed in Apache Parquet files.
    - **Lossy Compression** - Rewrites the least significant mantissa bits of floating-point values to zero within their
      error bounds, so the values are encoded more compactly in Apache Parquet files.
    - **Error** - Error type used throughout the crate, a single error type is used for simplicity.
- [modelardb_embedded](/crates/modelardb_embedded) - Library for reading from and writing to ModelarDB instances and
  data folders from programming languages.
    - **Error** - Error type used throughout the crate, a single error type is used for simplicity.
    - **C-API** - A C-API for using modelardb_embedded from other programming languages through a C-FFI.
    - **ModelarDB** - Module providing functionality for reading from and writing to ModelarDB instances and data folders.
- [modelardb_macros](/crates/modelardb_macros) - Library providing the procedural macros used throughout ModelarDB.
    - **Error** - Error type used throughout the crate, a single error type is used for simplicity.
- [modelardb_server](/crates/modelardb_server) - ModelarDB's DBMS server in the form of the binary `modelardbd`.
    - **Storage** - Buffers ingested data in memory, writes it to Delta Lake, and periodically compacts the tables and
      transfers their data to the remote object store.
    - **Cluster** - Manages edge and cloud nodes in the cluster and provides functionality for performing operations on
      all peer nodes and for balancing query workloads across multiple cloud nodes.
    - **Configuration** - Manages the configuration of the ModelarDB DBMS server and provides functionality for updating
      the configuration.
    - **Context** - A type that contains all of the components in the ModelarDB DBMS server and makes it easy to share and
      access them.
    - **Data Folders** - A type for managing data and metadata in a local data folder, an Amazon S3 bucket, or an
      Microsoft Azure Blob Storage container.
    - **Error** - Error type used throughout the crate, a single error type is used for simplicity.
    - **Remote** - A public interface to interact with the ModelarDB DBMS server using Apache Arrow Flight.
- [modelardb_storage](/crates/modelardb_storage) - Library providing functionality for reading from and writing to
  storage.
    - **Data Folder** - Module providing functionality for interacting with local and remote storage through a Delta Lake.
    - **Query** - Types that implement traits provided by Apache DataFusion so SQL queries can be executed for ModelarDB
      tables, including computing the values of generated columns.
    - **Error** - Error type used throughout the crate, a single error type is used for simplicity.
    - **Parser** - Extensions to Apache DataFusion's SQL parser. The first extension adds support for the
      `ERROR BOUND value[%]` and `AS (expression)` column options in `CREATE TABLE`. The second adds support for adding a
      `INCLUDE address[, address+]` clause before `SELECT`. The third adds support for
      `VACUUM [CLUSTER] [table_name[, table_name]+] [RETAIN num_seconds]` statements. The fourth adds support for
      `OPTIMIZE [CLUSTER] [table_name[, table_name]+] [TARGET num_bytes[unit]]` statements. The final extension adds
      support for `TRUNCATE [CLUSTER] table_name[, table_name]+` statements.
    - **Write-Ahead Log** - A segmented log for each table that persists ingested data before it is written to Delta
      Lake, so the data can be replayed if the server terminates before it is written.
- [modelardb_test](/crates/modelardb_test) - Library providing functionality for testing ModelarDB.
    - **Data Folder** - Functionality for creating data folders for use in tests.
    - **Table** - Constants and functionality for creating, writing to, and inspecting the table used in tests.
- [modelardb_types](/crates/modelardb_types) - Library of shared macros and types for use by the other crates.
    - **Error** - Error type used throughout the crate, a single error type is used for simplicity.
    - **Functions** - Functions for operating on the types.
    - **Macros** - Macros for casting arrays to their actual type and extracting arrays from a `RecordBatch`.
    - **Types** - Types used throughout the ModelarDB project, e.g., for representing timestamps, error bounds, and table
      metadata.

## Development

All code must be formatted according to the [Rust Style Guide](https://doc.rust-lang.org/nightly/style-guide/) using
[rustfmt](https://github.com/rust-lang/rustfmt). Subjects not covered in the style guide, or requirements specific to
this repository, are covered here.

### Documentation

All modules must have an accompanying doc comment that describes the general functionality of the module and its
content. Thus, a brief description of the central structs, functions, etc. should be included if important to understand
the module.

Functions and methods should be ordered by visibility and the order in which they are expected to be used. For example,
for a struct its public constructors should be placed first, then the most commonly used public methods, then the 2nd
most commonly used public methods, and so on. Private functions and methods should be placed right after the last public
function or method that calls them.

All public and private structs, traits, functions, and methods must have accompanying doc comments that describe their
purpose. Generally, these doc comments should include a description of the main parameters, the return value, and, if
beneficial, examples.

### Imports

All imports must be grouped such that the first group contains imports from the standard library, the second group
contains imports from external crates, and the third group contains imports from the crate itself. When importing,
constants and types should be imported directly, e.g., `use modelardb_types::types::TableMetadata;`, and functions
should be imported through the module name, e.g., `use modelardb_types::functions;`.

### Terminology

The following terminology must be used throughout the ModelarDB project.

- **maybe** - Used as a prefix for variables of type `Result` or `Option` to indicate it may contain a value.
- **try** - Used as a prefix for functions and methods that return `Result` or `Option` to indicate it may return a
  value.
- **table** - A relational table that stores data in Apache Parquet files managed by Delta Lake. Its columns can have
  error bounds or be generated from other columns.
- **query schema** - The schema of the data that can be read from a table, including its generated columns.
- **stored schema** - The schema of the data that is written to and stored in a table, i.e., the query schema without
  the generated columns.
- **metadata table** - A table that stores metadata in Apache Parquet files managed by Delta Lake, e.g., information
  about the tables and the cluster.

### Testing and Linting

All public and private functions must be appropriately covered by unit tests. Full coverage is intended, which means all
branches of computation within each function should be thoroughly tested.

In addition, the following commands must not return any warnings or errors for the code currently in main:

- [cargo build --all-targets](https://doc.rust-lang.org/cargo/commands/cargo-build.html)
- [cargo clippy --all-targets](https://github.com/rust-lang/rust-clippy)
- [cargo doc](https://doc.rust-lang.org/cargo/commands/cargo-doc.html)
- [cargo machete --with-metadata](https://github.com/bnjbvr/cargo-machete)
- [cargo test --all-targets](https://doc.rust-lang.org/cargo/commands/cargo-test.html)

### Crates

To avoid confusion and unnecessary dependencies, a list of crates used in the project is included. Note that this only
includes crates used for purposes such as logging, where multiple crates provide similar functionality.

- Async Runtime - [tokio](https://crates.io/crates/tokio)
- CLI Argument Parsing - [clap](https://crates.io/crates/clap)
- Logging - [tracing](https://crates.io/crates/tracing)
- Object Store Access - [deltalake](https://crates.io/crates/deltalake)
- Property-based Testing - [proptest](https://crates.io/crates/proptest)
- Random Number Generator - [rand](https://crates.io/crates/rand)
- TLS - [rustls](https://crates.io/crates/rustls)
- Temporary Files and Directories - [tempfile](https://crates.io/crates/tempfile)
- UUID - [uuid](https://crates.io/crates/uuid)
- gRPC - [tonic](https://crates.io/crates/tonic)
