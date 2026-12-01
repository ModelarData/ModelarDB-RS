# Copyright 2025 The ModelarDB Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import sys
import platform
import warnings
import sysconfig
import pathlib
from enum import Enum
from typing import Self

import pyarrow
from pyarrow import MapArray, RecordBatch, Schema, StringArray

from .cffi import ffi
from .error_bound import AbsoluteErrorBound, RelativeErrorBound
from .ffi_array import FFIArray


class ModelarDBType(Enum):
    """Different types of ModelarDB instances that the Operations API can interact with."""

    SingleEdge = 0
    ClusterEdge = 1
    ClusterCloud = 2
    DataFolder = 3


class Operations:
    """Class used to interact with a ModelarDB data folder or a ModelarDB node."""

    @staticmethod
    def __find_and_load_library():
        """Finds and loads the correct version of ModelarDB Embedded on this system.

        :raises RuntimeError: If there is no compatible version of ModelarDB Embedded.
        """

        # Inner function so __find_and_load_library() can call it despite being static.
        def __find_library(build: str) -> str:
            """Finds the correct version of ModelarDB Embedded on this system.

            :raises RuntimeError: If it is not executed on Linux, macOS, or Windows.
            """
            # Attempt to load the library installed as part of the Python package.
            library_folder = pathlib.Path(__file__).parent.parent.resolve()

            if sys.platform == "win32":
                # SHLIB_SUFFIX is not set and .pyd is used by Rust.
                library_name = "modelardb_embedded.pyd"
            else:
                library_name = "modelardb_embedded" + sysconfig.get_config_var(
                    "SHLIB_SUFFIX"
                )

            library_path = library_folder / library_name
            if library_path.exists():
                return library_path

            # Attempt to load the library compiled in the development repository.
            repository_root = pathlib.Path(
                __file__
            ).parent.parent.parent.parent.parent.parent.resolve()
            library_folder = repository_root / "target" / build

            match platform.system():
                case "Linux" | "FreeBSD":
                    library_path = library_folder / "libmodelardb_embedded.so"
                case "Darwin":
                    library_path = library_folder / "libmodelardb_embedded.dylib"
                case "Windows":
                    library_path = library_folder / "modelardb_embedded.dll"
                case _:
                    raise RuntimeError("Only Linux, FreeBSD, macOS, and Windows are supported.")

            if library_path.exists():
                return library_path

            raise RuntimeError(
                "The Rust modelardb_embedded library was not found, has it been compiled?"
            )

        # Compute the path to the current working directory to locate the library.
        try:
            library_path = __find_library("release")
        except RuntimeError:
            library_path = __find_library("debug")
            warnings.warn("Using debug build, compile with --release.", RuntimeWarning)

        return ffi.dlopen(str(library_path))

    # __library is a class variable to ensure the dynamic library's interface is
    # only defined once by ffi.cdef() and that it is loaded by ffi.dlopen() once.
    __library = __find_and_load_library()

    @classmethod
    def open_memory(cls):
        """Create an :obj:`Operations` data folder that manages data in memory.

        :return: The constructed :obj:`Operations`.
        :rtype: Operations
        """
        self: Operations = cls()

        self.__operations_ptr = self.__library.modelardb_embedded_open_memory()
        self.__is_data_folder = True

        if self.__operations_ptr == ffi.NULL:
            raise ValueError("Failed to create memory data folder.")

        return self

    @classmethod
    def open_local(cls, data_folder_path: str):
        """Create an :obj:`Operations` data folder that manages data in the local folder at `data_folder_path`.

        :param data_folder_path: The path of the data folder.
        :type data_folder_path: str
        :return: The constructed :obj:`Operations`.
        :rtype: Operations
        """
        self: Operations = cls()

        data_folder_path_ptr = ffi.new("char[]", bytes(data_folder_path, "UTF-8"))

        self.__operations_ptr = self.__library.modelardb_embedded_open_local(
            data_folder_path_ptr
        )
        self.__is_data_folder = True

        if self.__operations_ptr == ffi.NULL:
            raise ValueError("Failed to create local data folder.")

        return self

    @classmethod
    def open_s3(
        cls, endpoint: str, bucket_name: str, access_key_id: str, secret_access_key: str
    ):
        """Create an :obj:`Operations` data folder that manages data in an object store with a S3-compatible API.

        :param endpoint: The endpoint of the S3-compatible object store.
        :type endpoint: str
        :param bucket_name: The name of the bucket to read data from and write data to.
        :type bucket_name: str
        :param access_key_id: The access key id to use for authentication.
        :type access_key_id: str
        :param secret_access_key: The secret access key to use for authentication.
        :type secret_access_key: str
        :return: The constructed :obj:`Operations`.
        :rtype: Operations
        """
        self: Operations = cls()

        endpoint_ptr = ffi.new("char[]", bytes(endpoint, "UTF-8"))
        bucket_name_ptr = ffi.new("char[]", bytes(bucket_name, "UTF-8"))
        access_key_id_ptr = ffi.new("char[]", bytes(access_key_id, "UTF-8"))
        secret_access_key_ptr = ffi.new("char[]", bytes(secret_access_key, "UTF-8"))

        self.__operations_ptr = self.__library.modelardb_embedded_open_s3(
            endpoint_ptr, bucket_name_ptr, access_key_id_ptr, secret_access_key_ptr
        )
        self.__is_data_folder = True

        if self.__operations_ptr == ffi.NULL:
            raise ValueError("Failed to create S3 data folder.")

        return self

    @classmethod
    def open_azure(cls, account_name: str, access_key: str, container_name: str):
        """Create an :obj:`Operations` data folder that manages data in an object store with an Azure-compatible API.

        :param account_name: The account name to use for authentication.
        :type account_name: str
        :param access_key: The secret access key to use for authentication.
        :type access_key: str
        :param container_name: The name of the container to read data from and write data to.
        :type container_name: str
        :return: The constructed :obj:`Operations`.
        :rtype: Operations
        """
        self: Operations = cls()

        account_name_ptr = ffi.new("char[]", bytes(account_name, "UTF-8"))
        access_key_ptr = ffi.new("char[]", bytes(access_key, "UTF-8"))
        container_name_ptr = ffi.new("char[]", bytes(container_name, "UTF-8"))

        self.__operations_ptr = self.__library.modelardb_embedded_open_azure(
            account_name_ptr, access_key_ptr, container_name_ptr
        )
        self.__is_data_folder = True

        if self.__operations_ptr == ffi.NULL:
            raise ValueError("Failed to create Azure data folder.")

        return self

    @classmethod
    def connect(cls, url: str, token: None | str = None):
        """Create a connection to an :obj:`Operations` node.

        :param url: The URL of the ModelarDB node to connect to.
        :type url: str
        :param token: A bearer token to attach to every request, or ``None`` if no authentication is required.
        :type token: str, optional
        """
        self: Operations = cls()

        url_ptr = ffi.new("char[]", bytes(url, "UTF-8"))
        maybe_token_ptr = ffi.new("char[]", bytes(token, "UTF-8")) if token else ffi.NULL

        self.__operations_ptr = self.__library.modelardb_embedded_connect(url_ptr, maybe_token_ptr)
        self.__is_data_folder = False

        if self.__operations_ptr == ffi.NULL:
            raise ValueError("Failed to connect to ModelarDB node.")

        return self

    def __del__(self):
        """Close the connection to the local folder, object store, or node and deallocate the memory."""
        return_code = self.__library.modelardb_embedded_close(
            self.__operations_ptr, self.__is_data_folder
        )
        self.__check_return_code_and_raise_error(return_code)

    def modelardb_type(self) -> ModelarDBType:
        """Returns the type of the ModelarDB instance that :obj:`Operations` is connected to.

        :return: The type of the ModelarDB instance.
        :rtype: ModelarDBType
        """
        modelardb_type_int_ffi = ffi.new("int*")

        return_code = self.__library.modelardb_embedded_modelardb_type(
            self.__operations_ptr, self.__is_data_folder, modelardb_type_int_ffi
        )
        self.__check_return_code_and_raise_error(return_code)

        return ModelarDBType(modelardb_type_int_ffi[0])

    def create(
        self,
        table_name: str,
        schema: Schema,
        error_bounds: None | dict[str, AbsoluteErrorBound | RelativeErrorBound] = None,
        generated_columns: None | dict[str, str] = None,
    ):
        """Creates a table with `table_name`, the columns in `schema`, the error bounds in
        `error_bounds`, and the generated column expressions in `generated_columns`. Columns
        without an error bound or a generated column expression are stored losslessly. Strings
        and binaries use view types, so :meth:`schema` returns :class:`pyarrow.string_view()`
        for a column created as :class:`pyarrow.string()`.

        :param table_name: The name of the table to create.
        :type table_name: str
        :param schema: The schema of the table to create, including its generated columns.
        :type schema: Schema
        :param error_bounds: Absolute or relative error bounds for columns in `schema` with the
         type :class:`pyarrow.float32()`.
        :type error_bounds: dict[str, AbsoluteErrorBound | RelativeErrorBound], optional
        :param generated_columns: SQL expressions that compute columns in `schema` from the
         stored columns when the table is queried.
        :type generated_columns: dict[str, str], optional
        :raises ValueError: If incorrect arguments are provided.
        """
        table_name_ptr = ffi.new("char[]", bytes(table_name, "UTF-8"))

        schema_ptr = ffi.new("struct ArrowSchema*")
        schema_ptr_int = int(ffi.cast("uintptr_t", schema_ptr))
        schema._export_to_c(schema_ptr_int)

        # AbsoluteErrorBound is encoded as positive values, while RelativeErrorBound is encoded as negative values.
        error_bound_values = []
        for column_name, error_bound in (error_bounds or {}).items():
            if isinstance(error_bound, AbsoluteErrorBound):
                error_bound_values.append((column_name, error_bound.value))
            elif isinstance(error_bound, RelativeErrorBound):
                error_bound_values.append((column_name, -error_bound.value))
            else:
                raise ValueError(
                    "An error bound must be an AbsoluteErrorBound or a RelativeErrorBound."
                )

        error_bounds_array: MapArray = pyarrow.array(
            [error_bound_values], pyarrow.map_(pyarrow.string(), pyarrow.float32())
        )
        error_bounds_ffi = FFIArray.from_array(error_bounds_array)

        generated_columns_array: MapArray = pyarrow.array(
            [generated_columns or {}], pyarrow.map_(pyarrow.string(), pyarrow.string())
        )
        generated_columns_ffi = FFIArray.from_array(generated_columns_array)

        return_code = self.__library.modelardb_embedded_create(
            self.__operations_ptr,
            self.__is_data_folder,
            table_name_ptr,
            schema_ptr,
            error_bounds_ffi.array_ptr,
            error_bounds_ffi.schema_ptr,
            generated_columns_ffi.array_ptr,
            generated_columns_ffi.schema_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

    def tables(self) -> list[str]:
        """Returns the name of all the tables.

        :return: The name of all the tables.
        :rtype: list[str]
        :raises ValueError: If incorrect arguments are provided.
        """

        tables_ffi = FFIArray.from_type(StringArray)

        return_code = self.__library.modelardb_embedded_tables(
            self.__operations_ptr,
            self.__is_data_folder,
            tables_ffi.array_ptr,
            tables_ffi.schema_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

        return tables_ffi.array().to_pylist()

    def schema(self, table_name: str) -> Schema:
        """Returns the schema of the table with `table_name`.

        :param table_name: The name of the table to return a schema for.
        :type table_name: str
        :return: The schema of the table with `table_name`.
        :rtype: Schema
        :raises ValueError: If a table with `table_name` does not exist.
        """
        table_name_ptr = ffi.new("char[]", bytes(table_name, "UTF-8"))

        schema_ptr = ffi.new("struct ArrowSchema*")
        schema_ptr_int = int(ffi.cast("uintptr_t", schema_ptr))

        return_code = self.__library.modelardb_embedded_schema(
            self.__operations_ptr,
            self.__is_data_folder,
            table_name_ptr,
            schema_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

        return Schema._import_from_c(schema_ptr_int)

    def write(self, table_name: str, batch: RecordBatch):
        """Writes the data in `batch` to the table with `table_name`. The error bounds of the
        table are applied to the data. `batch` must contain the table's columns from
        :meth:`schema` without its generated columns.

        :param table_name: The name of the table to write to.
        :type table_name: str
        :param batch: The data to write.
        :type batch: RecordBatch
        :raises ValueError: If incorrect arguments are provided.
        """
        table_name_ptr = ffi.new("char[]", bytes(table_name, "UTF-8"))

        batch_ffi = FFIArray.from_array(batch)

        return_code = self.__library.modelardb_embedded_write(
            self.__operations_ptr,
            self.__is_data_folder,
            table_name_ptr,
            batch_ffi.array_ptr,
            batch_ffi.schema_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

    def read(self, sql: str) -> RecordBatch:
        """Executes an `sql` statement and returns the result.

        :param sql: An SQL statement.
        :type sql: str
        :return: The result of executing `sql`.
        :rtype: RecordBatch
        :raises ValueError: If incorrect arguments are provided.
        """
        sql_ptr = ffi.new("char[]", bytes(sql, "UTF-8"))

        batch_ffi = FFIArray.from_type(RecordBatch)

        return_code = self.__library.modelardb_embedded_read(
            self.__operations_ptr,
            self.__is_data_folder,
            sql_ptr,
            batch_ffi.array_ptr,
            batch_ffi.schema_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

        return batch_ffi.array()

    def copy(self, sql: str, target: Self, target_table_name: str):
        """Executes an `sql` statement and writes the result to the table with
        `target_table_name` in `target` with :meth:`write`. `target` must be a different
        :obj:`Operations` than `self`. Duplicate data is not dropped. The error bounds of the
        target table are applied to the result, so data copied from a table with error bounds
        can deviate more than either bound.

        :param sql: An SQL statement.
        :type sql: str
        :param target: :obj:`Operations` to write data from `self` to.
        :type target: Operations
        :param target_table_name: Name of the table to write data to.
        :type target_table_name: str
        :raises ValueError: If incorrect arguments are provided.
        """

        sql_ptr = ffi.new("char[]", bytes(sql, "UTF-8"))
        target_table_name_ptr = ffi.new("char[]", bytes(target_table_name, "UTF-8"))

        return_code = self.__library.modelardb_embedded_copy(
            self.__operations_ptr,
            self.__is_data_folder,
            sql_ptr,
            target.__operations_ptr,
            target.__is_data_folder,
            target_table_name_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

    def move(self, source_table_name: str, target: Self, target_table_name: str):
        """Moves all data from the table with `source_table_name` in `self` to the table with
        `target_table_name` in `target`. `target` must be a different :obj:`Operations` than
        `self`. Data written to the source table during the move is not removed. The error bounds
        of the target table are applied to the data, so data moved from a table with error
        bounds can deviate more than either bound.

        :param source_table_name: Name of the table to read data from.
        :type source_table_name: str
        :param target: :obj:`Operations` to write data from `self` to.
        :type target: Operations
        :param target_table_name: Name of the table to write data to.
        :type target_table_name: str
        :raises ValueError: If incorrect arguments are provided.
        """
        source_table_name_ptr = ffi.new("char[]", bytes(source_table_name, "UTF-8"))
        target_table_name_ptr = ffi.new("char[]", bytes(target_table_name, "UTF-8"))

        return_code = self.__library.modelardb_embedded_move(
            self.__operations_ptr,
            self.__is_data_folder,
            source_table_name_ptr,
            target.__operations_ptr,
            target.__is_data_folder,
            target_table_name_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

    def truncate(self, table_name: str):
        """Truncates the table with `table_name`.

        :param table_name: The name of the table to truncate.
        :type table_name: str
        :raises ValueError: If incorrect arguments are provided.
        """
        table_name_ptr = ffi.new("char[]", bytes(table_name, "UTF-8"))
        return_code = self.__library.modelardb_embedded_truncate(
            self.__operations_ptr, self.__is_data_folder, table_name_ptr
        )
        self.__check_return_code_and_raise_error(return_code)

    def drop(self, table_name: str):
        """Drops the table with `table_name`.

        :param table_name: The name of the table to drop.
        :type table_name: str
        :raises ValueError: If incorrect arguments are provided.
        """
        table_name_ptr = ffi.new("char[]", bytes(table_name, "UTF-8"))
        return_code = self.__library.modelardb_embedded_drop(
            self.__operations_ptr, self.__is_data_folder, table_name_ptr
        )
        self.__check_return_code_and_raise_error(return_code)

    def vacuum(self, table_name: str, retention_period_in_seconds: None | int = None):
        """Vacuum the table with `table_name`.

        :param table_name: The name of the table to vacuum.
        :type table_name: str
        :param retention_period_in_seconds: The retention period in seconds. Data older than the retention
         period is deleted. If `None`, the default retention period of 7 days is used.
        :type retention_period_in_seconds: int, optional
        :raises ValueError: If incorrect arguments are provided.
        """
        table_name_ptr = ffi.new("char[]", bytes(table_name, "UTF-8"))

        if retention_period_in_seconds is not None:
            retention_period_in_seconds_ptr = ffi.new("uint64_t*", retention_period_in_seconds)
        else:
            retention_period_in_seconds_ptr = ffi.NULL

        return_code = self.__library.modelardb_embedded_vacuum(
            self.__operations_ptr,
            self.__is_data_folder,
            table_name_ptr,
            retention_period_in_seconds_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

    def optimize(self, table_name: str, target_size_in_bytes: None | int = None):
        """Optimize the table with `table_name`.

        :param table_name: The name of the table to optimize.
        :type table_name: str
        :param target_size_in_bytes: The target file size in bytes. Many small files are merged
         into fewer larger files of approximately this size. If `None`, the default target size of
         64 MiB is used.
        :type target_size_in_bytes: int, optional
        :raises ValueError: If incorrect arguments are provided.
        """
        table_name_ptr = ffi.new("char[]", bytes(table_name, "UTF-8"))

        if target_size_in_bytes is not None:
            target_size_in_bytes_ptr = ffi.new("uint64_t*", target_size_in_bytes)
        else:
            target_size_in_bytes_ptr = ffi.NULL

        return_code = self.__library.modelardb_embedded_optimize(
            self.__operations_ptr,
            self.__is_data_folder,
            table_name_ptr,
            target_size_in_bytes_ptr,
        )
        self.__check_return_code_and_raise_error(return_code)

    def __check_return_code_and_raise_error(self, return_code: int):
        """Raises an appropriate exception based on the return code.

        param return_code: The return code returned by a Rust function.
        :type return_code: int
        :raises RuntimeError or ValueError: If `return_code` is not 0.
        """
        match return_code:
            case self.__library.RETURN_SUCCESS:
                pass  # No errors.
            case self.__library.RETURN_FAILURE:
                raise RuntimeError(
                    ffi.string(self.__library.modelardb_embedded_error()).decode(
                        "UTF-8"
                    )
                )
            case _:
                raise ValueError("Unknown return code.")


def open_memory() -> Operations:
    """Create an :obj:`Operations` data folder that manages data in memory.

    :return: The constructed :obj:`Operations`.
    :rtype: Operations
    """
    return Operations.open_memory()


def open_local(data_folder_path: str) -> Operations:
    """Create an :obj:`Operations` data folder that manages data in the local folder at `data_folder_path`.

    :param data_folder_path: The path of the data folder.
    :type data_folder_path: str
    :return: The constructed :obj:`Operations`.
    :rtype: Operations
    """
    return Operations.open_local(data_folder_path)


def open_s3(
    endpoint: str, bucket_name: str, access_key_id: str, secret_access_key: str
) -> Operations:
    """Create an :obj:`Operations` data folder that manages data in an object store with a S3-compatible API.

    :param endpoint: The endpoint of the S3-compatible object store.
    :type endpoint: str
    :param bucket_name: The name of the bucket to read data from and write data to.
    :type bucket_name: str
    :param access_key_id: The access key id to use for authentication.
    :type access_key_id: str
    :param secret_access_key: The secret access key to use for authentication.
    :type secret_access_key: str
    :return: The constructed :obj:`Operations`.
    :rtype: Operations
    """
    return Operations.open_s3(endpoint, bucket_name, access_key_id, secret_access_key)


def open_azure(account_name: str, access_key: str, container_name: str) -> Operations:
    """Create an :obj:`Operations` data folder that manages data in an object store with an Azure-compatible API.

    :param account_name: The account name to use for authentication.
    :type account_name: str
    :param access_key: The secret access key to use for authentication.
    :type access_key: str
    :param container_name: The name of the container to read data from and write data to.
    :type container_name: str
    :return: The constructed :obj:`Operations`.
    :rtype: Operations
    """
    return Operations.open_azure(account_name, access_key, container_name)


def connect(url: str, token: None | str = None) -> Operations:
    """Create a connection to an :obj:`Operations` node.

    :param url: The URL of the ModelarDB node to connect to.
    :type url: str
    :param token: A bearer token to attach to every request, or ``None`` if no authentication is required.
    :type token: str, optional
    """
    return Operations.connect(url, token)
