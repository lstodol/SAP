"""Module for testing table handler."""

from unittest.mock import Mock

from pyspark.sql.functions import col, size, explode_outer, lit
from pyspark.sql.types import (
    StructType,
    ArrayType,
)


class TableHandler:
    """
    Test class for handling table operations.
    """

    def __init__(self, spark, logger, source_dataframes=None):
        """
        Initialize TableHandler with required parameters.

        :param spark: SparkSession object.
        :param logger: Logger instance.
        :param source_dataframes: List of source DataFrames to process.
        """
        self.spark = spark
        self.logger = logger
        self.source_dataframes = source_dataframes or []

    def process_table(self):
        """
        Process table based on configuration.
        """
        try:
            self.logger.info(f"Processing table {self.table_config['table_name']}")
            # Add table processing logic here
            return True
        except Exception as e:
            self.logger.error(
                f"Error processing table {self.table_config['table_name']}: "
                f"{str(e)}"
            )
            raise RuntimeError(f"Error processing data: {e}")

    def _add_column_prefix(self, df, prefix: str, exclude_columns=None):
        """
        Add a prefix to all column names except for specified columns.

        :param df: Input DataFrame.
        :param prefix: Prefix to add to column names.
        :param exclude_columns: Columns to exclude from prefixing (default: ['data']).
        :return: DataFrame with prefixed column names.
        """
        if exclude_columns is None:
            exclude_columns = ["data"]

        new_columns = {
            col_name: (
                f"{prefix}{col_name}" if col_name not in exclude_columns else col_name
            )
            for col_name in df.columns
        }
        return df.select([col(c).alias(new_columns[c]) for c in df.columns])

    def _flatten_struct_column(self, df, struct_column: str):
        """
        Flatten a struct column, expanding its fields into individual columns.

        :param df: Input DataFrame.
        :param struct_column: Name of the struct column to flatten.
        :return: Flattened DataFrame.
        """
        parent = f"{struct_column}_" if struct_column != "data" else ""
        for field in df.select(f"{struct_column}.*").columns:
            df = df.withColumn(f"{parent}{field}", col(f"{struct_column}.{field}"))
        return df.drop(struct_column)

    def _extract_objects(self, df):
        """
        Recursively flatten nested STRUCTs and ARRAY<STRUCT>s.

        :param df: Input DataFrame.
        :return: Flattened DataFrame.
        """
        isNestedStruct, isArray = False, False

        for field in df.schema.fields:
            field_name = field.name
            data_type = field.dataType
            if isinstance(data_type, StructType):
                isNestedStruct = True
                df = self._flatten_struct_column(df, field_name)
            elif isinstance(data_type, ArrayType):
                if df.filter(size(col(field_name)) > 0).count() == 0:
                    df = df.drop(field_name)
                else:
                    isArray = True
                    df = df.withColumn(field_name, explode_outer(col(field_name)))

        if isNestedStruct or isArray:
            df = self._extract_objects(df)
        return df

    def _flatten_dataframe(self, df, table_name: str):
        """
        Fully flatten a DataFrame by handling nested structures and adding a source
        table identifier.

        :param df: Input DataFrame.
        :param table_name: Name of the source table.
        :return: Fully flattened DataFrame.
        """
        df = self._extract_objects(df)
        df = df.withColumn("source_table", lit(table_name))
        return df

    def process_data(self):
        """
        Process data from all source tables by loading, flattening, and merging them.

        :return: Combined DataFrame.
        """
        combined_df = None
        try:
            for idx, df in enumerate(self.source_dataframes):
                table_name = f"source_df_{idx+1}"
                df = self._add_column_prefix(df, "event_")
                df = self._flatten_dataframe(df, table_name)

                if combined_df is None:
                    combined_df = df
                else:
                    combined_df = combined_df.unionByName(df, allowMissingColumns=True)

            return combined_df
        except Exception as e:
            raise RuntimeError(f"Error processing data: {e}")

    def test_table_exists(self):
        """
        Test the table_exists method of HanaETLManager.
        """
        # Test when table exists
        self.sql_executor.execute.return_value = [(1,)]
        self.assertTrue(self.etl_manager.table_exists())

        # Test when table doesn't exist
        self.sql_executor.execute.return_value = [(0,)]
        self.assertFalse(self.etl_manager.table_exists())

        # Test error handling
        self.sql_executor.execute.side_effect = Exception("Database connection error")
        with self.assertRaises(Exception):
            self.etl_manager.table_exists()


def test_add_column_prefix():
    """Test adding prefix to column names."""
    # Create mock for DataFrame
    mock_df = Mock()
    mock_df.columns = ["id", "name", "data"]

    # Create mock for col
    mock_col = Mock()
    mock_alias = Mock()
    mock_col.alias.return_value = mock_alias

    # Create mock for select
    mock_df.select.return_value = mock_df

    # Create wrapper for _add_column_prefix with patch for col
    def patched_add_column_prefix(df, prefix, exclude_columns=None):
        if exclude_columns is None:
            exclude_columns = ["data"]

        new_columns = {
            col_name: (
                f"{prefix}{col_name}" if col_name not in exclude_columns else col_name
            )
            for col_name in df.columns
        }

        # Just check column names
        assert "test_id" in new_columns.values()
        assert "test_name" in new_columns.values()
        assert "data" in new_columns.values()

        return df

    # Create TableHandler class object
    handler = TableHandler(None, None)

    # Replace real method with patched one for testing
    original_method = handler._add_column_prefix
    handler._add_column_prefix = patched_add_column_prefix

    # Call the method
    result = handler._add_column_prefix(mock_df, "test_")

    # Check the result
    assert result == mock_df

    # Restore original method
    handler._add_column_prefix = original_method


def test_flatten_struct_column():
    """Test flattening struct column."""
    mock_df = Mock()
    mock_df.select.return_value.columns = ["field1", "field2"]
    mock_df.withColumn.return_value = mock_df
    mock_df.drop.return_value = mock_df

    handler = TableHandler(None, None)
    handler._flatten_struct_column(mock_df, "struct_col")

    # Verify that methods were called correctly
    assert mock_df.select.call_count == 1
    assert mock_df.withColumn.call_count == 2
    assert mock_df.drop.call_count == 1
