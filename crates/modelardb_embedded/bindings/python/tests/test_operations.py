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

"""Tests for the data folder operations exposed through the Python bindings.

Test methods suffixed with ``_error`` only verify that errors from the
underlying Rust implementation are propagated through the bindings and surface
as Python exceptions. The errors themselves are already tested in the Rust
implementation, so the specific error raised does not matter.
"""

import os
import unittest
from tempfile import TemporaryDirectory

import pyarrow
from pyarrow import RecordBatch, Schema

from modelardb import (
    AbsoluteErrorBound,
    ModelarDBType,
    Operations,
    RelativeErrorBound,
)

TABLE_NAME = "test_table"
MISSING_TABLE_NAME = "missing_table"
MISSING_COLUMN_NAME = "missing_column"


class TestOperations(unittest.TestCase):
    def test_data_folder_init(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)

            new_data_folder = Operations.open_local(temp_dir)
            self.assertEqual(data_folder.tables(), new_data_folder.tables())

    def test_data_folder_modelardb_type(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            self.assertEqual(data_folder.modelardb_type(), ModelarDBType.DataFolder)

    def test_data_folder_create(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            table_folder = os.path.join(temp_dir, "tables", TABLE_NAME)
            self.assertFalse(os.path.exists(table_folder))

            create_table_in_data_folder(data_folder)

            self.assertEqual(files_in_table_folder(temp_dir), ["_delta_log"])
            self.assertEqual(data_folder.tables(), [TABLE_NAME])

    def test_data_folder_create_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.create(
                    TABLE_NAME,
                    table_query_schema(),
                    {MISSING_COLUMN_NAME: AbsoluteErrorBound(1)},
                )

            error_message = f"Invalid Argument Error: The schema does not contain '{MISSING_COLUMN_NAME}'."
            self.assertEqual(error_message, str(context.exception))
            self.assertEqual(data_folder.tables(), [])

    def test_data_folder_create_with_invalid_error_bound(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(ValueError) as context:
                data_folder.create(TABLE_NAME, table_query_schema(), {"absolute_value": 1.0})

            error_message = "An error bound must be an AbsoluteErrorBound or a RelativeErrorBound."
            self.assertEqual(error_message, str(context.exception))
            self.assertEqual(data_folder.tables(), [])

    def test_data_folder_tables(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)

            self.assertEqual(data_folder.tables(), [TABLE_NAME])

    def test_data_folder_schema(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)

            schema = data_folder.schema(TABLE_NAME)
            self.assertEqual(schema, table_query_schema())

            # The schema should include the error bound or generated expression of each column.
            # Schema equality in pyarrow ignores metadata, so it is compared separately.
            self.assertEqual(
                [field.metadata for field in schema],
                [
                    None,
                    None,
                    {b"Error Bound": b"1"},
                    {b"Generated As": b"(absolute_value + relative_value)"},
                    {b"Error Bound": b"5%"},
                    None,
                ],
            )

    def test_data_folder_schema_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.schema(MISSING_TABLE_NAME)

            error_message = f"Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist."
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_write(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)

            self.assertEqual(len(files_in_table_folder(temp_dir)), 1)
            data_folder.write(TABLE_NAME, table_stored_record_batch())

            self.assertEqual(len(files_in_table_folder(temp_dir)), 2)

    def test_data_folder_write_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.write(MISSING_TABLE_NAME, table_stored_record_batch())

            error_message = f"Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist."
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_read(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)

            data_folder.write(TABLE_NAME, table_stored_record_batch())

            actual_result = data_folder.read(f"SELECT * FROM {TABLE_NAME}")
            self.assertEqual(actual_result, table_query_record_batch())

    def test_data_folder_read_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.read(f"SELECT * FROM {MISSING_TABLE_NAME}")

            error_message = f"DataFusion Error: Error during planning: table 'datafusion.public.{MISSING_TABLE_NAME}' not found"
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_copy(self):
        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:
            source_data_folder = Operations.open_local(source_temp_dir)
            create_table_in_data_folder(source_data_folder)
            source_data_folder.write(TABLE_NAME, table_stored_record_batch())

            target_data_folder = Operations.open_local(target_temp_dir)
            create_table_in_data_folder(target_data_folder)

            sql = f"SELECT timestamp, lossless_value, absolute_value, relative_value, text_value FROM {TABLE_NAME}"
            source_data_folder.copy(sql, target_data_folder, TABLE_NAME)

            # After copying the data it should be in both tables.
            sql = f"SELECT * FROM {TABLE_NAME}"
            self.assertEqual(source_data_folder.read(sql), table_query_record_batch())
            self.assertEqual(target_data_folder.read(sql), table_query_record_batch())

    def test_data_folder_copy_error(self):
        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:
            source_data_folder = Operations.open_local(source_temp_dir)
            target_data_folder = Operations.open_local(target_temp_dir)

            with self.assertRaises(RuntimeError) as context:
                sql = f"SELECT * FROM {MISSING_TABLE_NAME}"
                source_data_folder.copy(sql, target_data_folder, MISSING_TABLE_NAME)

            error_message = f"DataFusion Error: Error during planning: table 'datafusion.public.{MISSING_TABLE_NAME}' not found"
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_copy_to_same_data_folder_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)

            with self.assertRaises(RuntimeError) as context:
                sql = f"SELECT timestamp, lossless_value, absolute_value, relative_value, text_value FROM {TABLE_NAME}"
                data_folder.copy(sql, data_folder, TABLE_NAME)

            error_message = "Invalid Argument Error: The source and target cannot be the same data folder or client."
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_move(self):
        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:
            source_data_folder = Operations.open_local(source_temp_dir)
            create_table_in_data_folder(source_data_folder)
            source_data_folder.write(TABLE_NAME, table_stored_record_batch())

            target_data_folder = Operations.open_local(target_temp_dir)
            create_table_in_data_folder(target_data_folder)

            source_data_folder.move(TABLE_NAME, target_data_folder, TABLE_NAME)

            sql = f"SELECT * FROM {TABLE_NAME}"
            self.assertEqual(source_data_folder.read(sql).num_rows, 0)
            self.assertEqual(target_data_folder.read(sql), table_query_record_batch())

    def test_data_folder_move_error(self):
        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:
            source_data_folder = Operations.open_local(source_temp_dir)
            target_data_folder = Operations.open_local(target_temp_dir)

            with self.assertRaises(RuntimeError) as context:
                source_data_folder.move(MISSING_TABLE_NAME, target_data_folder, MISSING_TABLE_NAME)

            error_message = f"Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist."
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_move_to_same_data_folder_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)

            with self.assertRaises(RuntimeError) as context:
                data_folder.move(TABLE_NAME, data_folder, TABLE_NAME)

            error_message = "Invalid Argument Error: The source and target cannot be the same data folder or client."
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_truncate(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)
            data_folder.write(TABLE_NAME, table_stored_record_batch())

            data_folder.truncate(TABLE_NAME)

            self.assertEqual(data_folder.tables(), [TABLE_NAME])
            self.assertEqual(data_folder.read(f"SELECT * FROM {TABLE_NAME}").num_rows, 0)

    def test_data_folder_truncate_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.truncate(MISSING_TABLE_NAME)

            error_message = f"Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist."
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_drop(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)
            self.assertEqual(data_folder.tables(), [TABLE_NAME])

            data_folder.drop(TABLE_NAME)

            self.assertFalse(os.path.exists(os.path.join(temp_dir, "tables", TABLE_NAME)))
            self.assertEqual(data_folder.tables(), [])

    def test_data_folder_drop_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.drop(MISSING_TABLE_NAME)

            error_message = f"Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist."
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_vacuum(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)
            data_folder.write(TABLE_NAME, table_stored_record_batch())
            data_folder.truncate(TABLE_NAME)

            # The file should still exist on disk even though it is no longer active.
            self.assertEqual(len(files_in_table_folder(temp_dir)), 2)

            data_folder.vacuum(TABLE_NAME, retention_period_in_seconds=0)

            # Only the Delta Lake log should remain in the table folder.
            self.assertEqual(files_in_table_folder(temp_dir), ["_delta_log"])

    def test_data_folder_vacuum_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.vacuum(MISSING_TABLE_NAME)

            error_message = f"Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist."
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_optimize(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_table_in_data_folder(data_folder)

            # Each write is a separate commit, so four writes produce four small files.
            for _ in range(4):
                data_folder.write(TABLE_NAME, table_stored_record_batch())
            self.assertEqual(len(files_in_table_folder(temp_dir)), 5)

            data_folder.optimize(TABLE_NAME)

            # Vacuum to remove the stale files left by the merge.
            data_folder.vacuum(TABLE_NAME, retention_period_in_seconds=0)

            # The small files should be merged into a single active file alongside the _delta_log folder.
            self.assertEqual(len(files_in_table_folder(temp_dir)), 2)

    def test_data_folder_optimize_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.optimize(MISSING_TABLE_NAME)

            error_message = f"Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' does not exist."
            self.assertEqual(error_message, str(context.exception))


def create_table_in_data_folder(data_folder: Operations):
    data_folder.create(
        TABLE_NAME,
        table_query_schema(),
        {
            "absolute_value": AbsoluteErrorBound(1),
            "relative_value": RelativeErrorBound(5),
        },
        {"generated_value": "absolute_value + relative_value"},
    )


def table_query_schema() -> Schema:
    return pyarrow.schema(
        [
            ("timestamp", pyarrow.timestamp("us")),
            ("lossless_value", pyarrow.float32()),
            ("absolute_value", pyarrow.float32()),
            ("generated_value", pyarrow.float32()),
            ("relative_value", pyarrow.float32()),
            ("text_value", pyarrow.string_view()),
        ]
    )


def table_query_record_batch() -> RecordBatch:
    return pyarrow.RecordBatch.from_pydict(
        {
            "timestamp": [0, 1, 2],
            "lossless_value": [0.0, 1.0, 2.0],
            "absolute_value": [0.0, 1.0, 2.0],
            "generated_value": [0.0, 2.0, 4.0],
            "relative_value": [0.0, 1.0, 2.0],
            "text_value": ["0", "1", "2"],
        },
        table_query_schema(),
    )


def table_stored_record_batch() -> RecordBatch:
    return table_query_record_batch().drop_columns(["generated_value"])


def files_in_table_folder(temp_dir: str) -> list[str]:
    return os.listdir(os.path.join(temp_dir, "tables", TABLE_NAME))
