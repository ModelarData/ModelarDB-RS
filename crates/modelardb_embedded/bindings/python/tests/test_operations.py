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

import datetime
import os
import unittest
from tempfile import TemporaryDirectory

import pyarrow
from pyarrow import RecordBatch, Schema

from modelardb import (
    AbsoluteErrorBound,
    Aggregate,
    ModelarDBType,
    NormalTable,
    Operations,
    RelativeErrorBound,
    TimeSeriesTable,
)

NORMAL_TABLE_NAME = "normal_table"
TIME_SERIES_TABLE_NAME = "time_series_table"
MISSING_TABLE_NAME = "missing_table"


class TestOperations(unittest.TestCase):
    def test_data_folder_init(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_tables_in_data_folder(data_folder)

            new_data_folder = Operations.open_local(temp_dir)
            self.assertEqual(data_folder.tables(), new_data_folder.tables())

    def test_data_folder_modelardb_type(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            self.assertEqual(data_folder.modelardb_type(), ModelarDBType.DataFolder)

    def test_data_folder_create_normal_table(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            table_folder = os.path.join(temp_dir, "tables", NORMAL_TABLE_NAME)
            self.assertFalse(os.path.exists(table_folder))

            data_folder.create(NORMAL_TABLE_NAME, NormalTable(normal_table_schema()))

            self.assertTrue(os.path.exists(table_folder))
            self.assertEqual(len(os.listdir(table_folder)), 1)

    def test_data_folder_create_time_series_table(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            expected_schema = time_series_table_query_schema()
            time_series_table_type = TimeSeriesTable(
                expected_schema,
                {
                    "field_one": AbsoluteErrorBound(1),
                    "field_two": RelativeErrorBound(10),
                },
                {"field_three": "field_one + field_two"},
            )

            time_series_table_folder = os.path.join(temp_dir, "tables", TIME_SERIES_TABLE_NAME)
            self.assertFalse(os.path.exists(time_series_table_folder))

            data_folder.create(TIME_SERIES_TABLE_NAME, time_series_table_type)

            self.assertTrue(os.path.exists(time_series_table_folder))
            self.assertEqual(len(os.listdir(time_series_table_folder)), 1)

    def test_data_folder_create_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.create(NORMAL_TABLE_NAME, NormalTable(pyarrow.schema([])))

            error_message = (
                "ModelarDB Storage Error: Delta Lake Error: Generic error: At least one column must be "
                "defined to create a table."
            )
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_tables(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_tables_in_data_folder(data_folder)

            self.assertEqual(
                data_folder.tables(), [NORMAL_TABLE_NAME, TIME_SERIES_TABLE_NAME]
            )

    def test_data_folder_schema(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_tables_in_data_folder(data_folder)

            actual_normal_table_schema = data_folder.schema(NORMAL_TABLE_NAME)
            self.assertEqual(actual_normal_table_schema, normal_table_schema())

            actual_time_series_table_schema = data_folder.schema(TIME_SERIES_TABLE_NAME)
            self.assertEqual(actual_time_series_table_schema, time_series_table_query_schema())

    def test_data_folder_schema_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.schema(MISSING_TABLE_NAME)

            error_message = (
                f"Invalid Argument Error: {MISSING_TABLE_NAME} is not a table."
            )
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_write(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_tables_in_data_folder(data_folder)

            time_series_table_folder = os.path.join(temp_dir, "tables", TIME_SERIES_TABLE_NAME)
            self.assertEqual(len(os.listdir(time_series_table_folder)), 1)

            data_folder.write(TIME_SERIES_TABLE_NAME,
                              unsorted_time_series_table_data_without_generated_column())
            self.assertEqual(len(os.listdir(time_series_table_folder)), 3)

    def test_data_folder_write_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.write(MISSING_TABLE_NAME,
                                  unsorted_time_series_table_data_without_generated_column())

            error_message = (
                f"Invalid Argument Error: {MISSING_TABLE_NAME} is not a table."
            )
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_read(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_tables_in_data_folder(data_folder)

            data_folder.write(TIME_SERIES_TABLE_NAME,
                              unsorted_time_series_table_data_without_generated_column())

            actual_result = data_folder.read(f"SELECT * FROM {TIME_SERIES_TABLE_NAME}")
            self.assertEqual(
                sort_by_tag_and_timestamp(actual_result),
                sorted_time_series_table_data_with_generated_column(),
            )

    def test_data_folder_read_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.read(f"SELECT * FROM {MISSING_TABLE_NAME}")

            error_message = (
                f"DataFusion Error: Error during planning: table 'datafusion.public.{MISSING_TABLE_NAME}' "
                f"not found"
            )
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_copy(self):
        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:
                source_data_folder = Operations.open_local(source_temp_dir)
                create_tables_in_data_folder(source_data_folder)

                expected_result = normal_table_data()
                source_data_folder.write(NORMAL_TABLE_NAME, expected_result)

                target_data_folder = Operations.open_local(target_temp_dir)
                create_tables_in_data_folder(target_data_folder)

                sql = f"SELECT * FROM {NORMAL_TABLE_NAME}"
                source_data_folder.copy(
                    sql, target_data_folder, NORMAL_TABLE_NAME
                )

                # After copying the data it should also be in target_table.
                self.assertEqual(source_data_folder.read(sql), expected_result)
                self.assertEqual(target_data_folder.read(sql), expected_result)

    def test_data_folder_copy_error(self):
        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:
                source_data_folder = Operations.open_local(source_temp_dir)
                target_data_folder = Operations.open_local(target_temp_dir)

                with self.assertRaises(RuntimeError) as context:
                    sql = f"SELECT * FROM {MISSING_TABLE_NAME}"
                    source_data_folder.copy(
                        sql, target_data_folder, MISSING_TABLE_NAME
                    )

                error_message = f"Invalid Argument Error: {MISSING_TABLE_NAME} is not a normal table."
                self.assertEqual(error_message, str(context.exception))



        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:

            self.assertEqual(error_message, str(context.exception))

        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:




    def test_data_folder_move(self):
        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:
                source_data_folder = Operations.open_local(source_temp_dir)
                create_tables_in_data_folder(source_data_folder)

                source_data_folder.write(TIME_SERIES_TABLE_NAME,
                                         unsorted_time_series_table_data_without_generated_column())

                target_data_folder = Operations.open_local(target_temp_dir)
                create_tables_in_data_folder(target_data_folder)

                source_data_folder.move(
                    TIME_SERIES_TABLE_NAME, target_data_folder, TIME_SERIES_TABLE_NAME
                )

                self.assertEqual(
                    source_data_folder.read_time_series_table(TIME_SERIES_TABLE_NAME).num_rows, 0
                )

                expected_result = sorted_time_series_table_data_with_generated_column()
                self.assertEqual(
                    sort_by_tag_and_timestamp(
                        target_data_folder.read_time_series_table(TIME_SERIES_TABLE_NAME)
                    ),
                    expected_result,
                )

    def test_data_folder_move_error(self):
        with TemporaryDirectory() as source_temp_dir, TemporaryDirectory() as target_temp_dir:
                source_data_folder = Operations.open_local(source_temp_dir)
                target_data_folder = Operations.open_local(target_temp_dir)

                with self.assertRaises(RuntimeError) as context:
                    source_data_folder.move(
                        MISSING_TABLE_NAME, target_data_folder, MISSING_TABLE_NAME
                    )

                error_message = (
                    f"Invalid Argument Error: {MISSING_TABLE_NAME} and {MISSING_TABLE_NAME} are not both "
                    f"normal tables or time series tables."
                )
                self.assertEqual(error_message, str(context.exception))

    def test_data_folder_truncate(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_tables_in_data_folder(data_folder)

            data_folder.write(TIME_SERIES_TABLE_NAME,
                              unsorted_time_series_table_data_without_generated_column())

            data_folder.truncate(TIME_SERIES_TABLE_NAME)

            self.assertTrue(TIME_SERIES_TABLE_NAME in data_folder.tables())
            self.assertEqual(data_folder.read_time_series_table(TIME_SERIES_TABLE_NAME).num_rows, 0)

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
            create_tables_in_data_folder(data_folder)
            self.assertTrue(TIME_SERIES_TABLE_NAME in data_folder.tables())

            data_folder.drop(TIME_SERIES_TABLE_NAME)

            self.assertFalse(
                os.path.exists(os.path.join(temp_dir, "tables", TIME_SERIES_TABLE_NAME))
            )
            self.assertFalse(TIME_SERIES_TABLE_NAME in data_folder.tables())

    def test_data_folder_drop_error(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)

            with self.assertRaises(RuntimeError) as context:
                data_folder.drop(MISSING_TABLE_NAME)

            error_message = (
                f"ModelarDB Storage Error: Invalid Argument Error: Table with name '{MISSING_TABLE_NAME}' "
                f"does not exist."
            )
            self.assertEqual(error_message, str(context.exception))

    def test_data_folder_vacuum(self):
        with TemporaryDirectory() as temp_dir:
            data_folder = Operations.open_local(temp_dir)
            create_tables_in_data_folder(data_folder)

            data_folder.write(TIME_SERIES_TABLE_NAME,
                              unsorted_time_series_table_data_without_generated_column())
            data_folder.truncate(TIME_SERIES_TABLE_NAME)

            # The files should still exist on disk even though they are no longer active.
            folder_path = os.path.join(
                temp_dir, "tables", TIME_SERIES_TABLE_NAME, "field_column=2", "tag=tag_one"
            )
            file_count = len(os.listdir(folder_path))
            self.assertEqual(file_count, 1)

            data_folder.vacuum(TIME_SERIES_TABLE_NAME, retention_period_in_seconds=0)

            # No files should remain in the tag folder.
            file_count = len(os.listdir(folder_path))
            self.assertEqual(file_count, 0)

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
            create_tables_in_data_folder(data_folder)

            # Each write is a separate commit, so four writes produce multiple small files.
            for _ in range(4):
                data_folder.write(
                    TIME_SERIES_TABLE_NAME,
                    unsorted_time_series_table_data_without_generated_column(),
                )

            folder_path = os.path.join(
                temp_dir, "tables", TIME_SERIES_TABLE_NAME, "field_column=2", "tag=tag_one"
            )
            file_count = len(os.listdir(folder_path))
            self.assertEqual(file_count, 4)

            data_folder.optimize(TIME_SERIES_TABLE_NAME)

            # Vacuum to remove the stale files left by the merge.
            data_folder.vacuum(TIME_SERIES_TABLE_NAME, retention_period_in_seconds=0)

            # The small files should be merged into a single active file.
            file_count = len(os.listdir(folder_path))
            self.assertEqual(file_count, 1)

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
            ("absolute_value", pyarrow.float32()),
            ("generated_value", pyarrow.float32()),
            ("relative_value", pyarrow.float32()),
        ]
    )


def table_query_record_batch() -> RecordBatch:
    return pyarrow.RecordBatch.from_pydict(
        {
            "timestamp": [0, 1, 2],
            "absolute_value": [0.0, 1.0, 2.0],
            "generated_value": [0.0, 2.0, 4.0],
            "relative_value": [0.0, 1.0, 2.0],
        },
        table_query_schema(),
    )


def table_stored_record_batch() -> RecordBatch:
    return table_query_record_batch().drop_columns(["generated_value"])


def files_in_table_folder(temp_dir: str) -> list[str]:
    return os.listdir(os.path.join(temp_dir, "tables", TABLE_NAME))
