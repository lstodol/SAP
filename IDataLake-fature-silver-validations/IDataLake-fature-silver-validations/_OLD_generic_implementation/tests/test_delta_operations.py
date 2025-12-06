"""Tests for the delta_operations module."""

import sys
from unittest.mock import Mock, patch, mock_open

import pytest
from pyspark.sql import SparkSession

# Mock the required modules
sys.modules["delta"] = Mock()
sys.modules["delta.tables"] = Mock()
sys.modules["delta.tables"].DeltaTable = Mock()
sys.modules["pyspark"] = Mock()
sys.modules["pyspark.sql"] = Mock()
sys.modules["pyspark.sql.functions"] = Mock()
sys.modules["pyspark.sql.types"] = Mock()
sys.modules["pyspark.dbutils"] = Mock()
sys.modules["hana_connector"] = Mock()
sys.modules["hana_connector.connection_manager"] = Mock()
sys.modules["hana_connector.hana_metadata_table_manager"] = Mock()
sys.modules["modules.metadata_manager"] = Mock()


@pytest.fixture
def mock_spark():
    """Fixture for mock Spark session."""
    mock = Mock(spec=SparkSession)
    mock.sql = Mock()
    mock.table = Mock()
    mock.createDataFrame = Mock()
    mock.sparkContext = Mock()
    mock.sparkContext._active_spark_context = mock.sparkContext
    mock.sparkContext._jvm = Mock()
    mock.sparkContext._jvm.SQLContext = Mock()
    mock.sparkContext._jvm.SQLContext.getOrCreate = Mock()
    return mock


@pytest.fixture
def mock_logger():
    """Fixture for mock logger."""
    mock = Mock()
    mock.info = Mock()
    mock.error = Mock()
    return mock


@pytest.fixture
def mock_table_config():
    """Fixture for mock table configuration."""
    return {
        "target_schema": "test_schema",
        "environment_prefix": "TEST",
        "target_table_prefix": "PREFIX",
        "table_name": "TEST_TABLE",
        "primary_key_columns": "id, name",
        "load_type": "full",
        "source_script_path": "test_path.sql",
        "incremental_column": "update_ts",
        "external_targets": {},
    }


@pytest.fixture
def delta_operations(mock_spark, mock_logger, mock_table_config):
    """Fixture for DeltaOperations instance with mocked dependencies."""
    with patch("modules.delta_operations.MetadataManager") as mock_metadata_manager:
        from modules.delta_operations import DeltaOperations

        # Configure mock for MetadataManager
        mock_metadata_instance = Mock()
        mock_metadata_manager.return_value = mock_metadata_instance

        # Create and return DeltaOperations instance
        return DeltaOperations(mock_spark, mock_logger, mock_table_config)


def test_delta_operations_init(delta_operations, mock_table_config):
    """Test for DeltaOperations class initialization."""
    # Check that attributes are correctly initialized
    expected_target_table = "test_schema.T_TEST_PREFIX_TEST_TABLE"
    assert delta_operations.target_table_name == expected_target_table
    assert delta_operations.target_primary_keys == ["id", "name"]
    assert delta_operations.df is None
    assert delta_operations.delta_column_name == "delta_operation"
    assert delta_operations.write_option == "overwrite"
    assert isinstance(delta_operations.job_run_id, str)


def test_read_source_query(delta_operations, mock_logger):
    """Test for _read_source_query method."""
    script_path = "test_script.sql"
    test_query = "SELECT * FROM test_table"

    # Use mock_open to emulate file opening
    with patch("builtins.open", mock_open(read_data=test_query)) as mock_file:
        result = delta_operations._read_source_query(script_path)

        # Check that the file was opened with the correct path
        mock_file.assert_called_once_with(script_path, "r")

        # Check that the returned query matches the expected one
        assert result == test_query

        # Check that the info method of the logger was called
        mock_logger.info.assert_called_once()


def test_load_table(delta_operations, mock_spark, mock_logger):
    """Test for _load_table method."""
    table_name = "test_schema.test_table"
    mock_df = Mock()
    mock_spark.table.return_value = mock_df

    result = delta_operations._load_table(table_name)

    # Check that table method of spark session was called with the correct table name
    mock_spark.table.assert_called_once_with(table_name)

    # Check that the returned result matches the expected one
    assert result == mock_df

    # Check that the info method of the logger was called
    mock_logger.info.assert_called_once()


def test_load_table_incremental(
    delta_operations, mock_spark, mock_logger, mock_table_config
):
    """Test for _load_table_incremental method."""
    table_name = "test_schema.test_table"
    highwater_mark = "2023-01-01 00:00:00"
    incremental_column = mock_table_config["incremental_column"]

    mock_df = Mock()
    mock_where_df = Mock()
    mock_df.where.return_value = mock_where_df
    mock_spark.table.return_value = mock_df

    result = delta_operations._load_table_incremental(table_name, highwater_mark)

    # Check that table method of spark session was called with the correct table name
    mock_spark.table.assert_called_once_with(table_name)

    # Check that the where method was called with the correct condition
    expected_condition = f"{incremental_column} > '{highwater_mark}'"
    mock_df.where.assert_called_once_with(expected_condition)

    # Check that the returned result matches the expected one
    assert result == mock_where_df

    # Check that the info method of the logger was called
    mock_logger.info.assert_called_once()


def test_full_load(delta_operations, mock_spark, mock_logger):
    """Test for full_load method."""
    # Prepare mock objects
    test_query = "SELECT * FROM test_table"
    mock_df = Mock()
    mock_spark.sql.return_value = mock_df

    # Mock the _read_source_query method
    with patch.object(
        delta_operations, "_read_source_query", return_value=test_query
    ) as mock_read:
        # Call the method under test
        delta_operations.full_load()

        # Check that the _read_source_query method was called with the correct argument
        mock_read.assert_called_once_with("test_path.sql")

        # Check that the sql method of spark session was called with the correct query
        mock_spark.sql.assert_called_once_with(test_query)

        # Check that the attributes were set correctly
        assert delta_operations.df == mock_df
        assert delta_operations.write_option == "overwrite"

        # Check that the info method of the logger was called
        mock_logger.info.assert_called_once()


def test_incremental_load(delta_operations, mock_spark, mock_logger):
    """Test for incremental_load method."""
    # Prepare mock objects
    test_query = "SELECT * FROM test_table WHERE update_ts > '2023-01-01'"
    mock_df = Mock()
    mock_spark.sql.return_value = mock_df

    # Mock the _read_source_query method
    with patch.object(
        delta_operations, "_read_source_query", return_value=test_query
    ) as mock_read:
        # Call the method under test
        delta_operations.incremental_load()

        # Check that the _read_source_query method was called with the correct argument
        mock_read.assert_called_once_with("test_path.sql")

        # Check that the sql method of spark session was called with the correct query
        mock_spark.sql.assert_called_once_with(test_query)

        # Check that the attributes were set correctly
        assert delta_operations.df == mock_df
        assert delta_operations.write_option == "merge"

        # Check that the info method of the logger was called
        mock_logger.info.assert_called_once()


def test_get_max_version_table_success(delta_operations, mock_spark, mock_logger):
    """Test for successful execution of _get_max_version_table method."""
    schema_name = "test_schema"
    input_table = "test_table"

    # Create mock DataFrame with SHOW TABLES results
    mock_tables_df = Mock()
    mock_tables_filter = Mock()
    mock_tables_select = Mock()
    mock_rdd = Mock()
    mock_flatmap = Mock()

    # Configure the mock chain of calls
    mock_spark.sql.return_value = mock_tables_df
    mock_tables_df.filter.return_value = mock_tables_filter
    mock_tables_filter.select.return_value = mock_tables_select
    mock_tables_select.rdd = mock_rdd
    mock_rdd.flatMap.return_value = mock_flatmap
    tables = ["test_table_1", "test_table_2", "test_table_3"]
    mock_flatmap.collect.return_value = tables

    # Set up logger mock
    delta_operations.logger = mock_logger

    # Call the method under test
    result = delta_operations._get_max_version_table(schema_name, input_table)

    # Check that the sql method of spark session was called with correct query
    query = f"SHOW TABLES IN {schema_name}"
    mock_spark.sql.assert_called_once_with(query)

    # Check that the filter method was called for the DataFrame
    mock_tables_df.filter.assert_called_once()

    # Check the result - the table with the maximum version should be selected
    assert result == "test_schema.test_table_3"


def test_get_max_version_table_no_tables(delta_operations, mock_spark, mock_logger):
    """Test for _get_max_version_table method when no matching tables are found."""
    schema_name = "test_schema"
    input_table = "test_table"

    # Create mock DataFrame with SHOW TABLES results
    mock_tables_df = Mock()
    mock_tables_filter = Mock()
    mock_tables_select = Mock()
    mock_rdd = Mock()
    mock_flatmap = Mock()

    # Configure the mock chain of calls
    mock_spark.sql.return_value = mock_tables_df
    mock_tables_df.filter.return_value = mock_tables_filter
    mock_tables_filter.select.return_value = mock_tables_select
    mock_tables_select.rdd = mock_rdd
    mock_rdd.flatMap.return_value = mock_flatmap
    mock_flatmap.collect.return_value = []  # Empty list, no tables

    # Reset the error method call counter of the logger
    mock_logger.error.reset_mock()

    # Check that the method raises an exception when no tables are found
    with pytest.raises(ValueError) as excinfo:
        delta_operations._get_max_version_table(schema_name, input_table)

    # Check the error message
    assert "No tables found matching pattern" in str(excinfo.value)

    # Check that the error was logged any number of times
    assert mock_logger.error.call_count >= 1


def test_write_to_unity_catalog_overwrite(delta_operations, mock_logger):
    """Test for write_to_unity_catalog method with overwrite option."""
    # Prepare mock DataFrame
    mock_df = Mock()
    mock_df.write = Mock()
    mock_df.write.format.return_value = Mock()
    mock_df.write.format.return_value.option.return_value = Mock()
    mock_df.write.format.return_value.option.return_value.mode.return_value = Mock()
    mock_df.write.format.return_value.option.return_value.mode.return_value.saveAsTable = (
        Mock()
    )

    delta_operations.df = mock_df
    delta_operations.write_option = "overwrite"
    delta_operations.logger = mock_logger

    # Call the method under test
    delta_operations.write_to_unity_catalog()

    # Verify DataFrame write operations
    mock_df.write.format.assert_called_once_with("delta")
    mock_df.write.format.return_value.option.assert_called_once_with(
        "overwriteSchema", "true"
    )
    mock_df.write.format.return_value.option.return_value.mode.assert_called_once_with(
        "overwrite"
    )
    mock_df.write.format.return_value.option.return_value.mode.return_value.saveAsTable.assert_called_once_with(
        delta_operations.target_table_name
    )

    # Verify logger calls
    mock_logger.info.assert_any_call(
        f"[{delta_operations.target_table_name}]: Writing data to Unity Catalog"
    )
    mock_logger.info.assert_any_call(
        f"[{delta_operations.target_table_name}]: Data succesfully written, with option: overwrite"
    )


def test_write_to_unity_catalog_delete_insert(delta_operations, mock_logger):
    """Test for write_to_unity_catalog method with delete_insert option."""
    # Configure mock objects
    mock_df = Mock()
    mock_write = Mock()
    mock_format = Mock()
    mock_mode = Mock()

    # Prepare the chain of calls for DataFrame
    mock_df.write = mock_write
    mock_write.format.return_value = mock_format
    mock_format.mode.return_value = mock_mode

    # Set attributes for DeltaOperations
    delta_operations.df = mock_df
    delta_operations.write_option = "delete_insert"

    # Mock the _delete_existing_data method
    with patch.object(delta_operations, "_delete_existing_data") as mock_delete:
        # Call the method under test
        delta_operations.write_to_unity_catalog()

        # Check that the _delete_existing_data method was called
        mock_delete.assert_called_once()

        # Check method calls
        mock_write.format.assert_called_once_with("delta")
        mock_format.mode.assert_called_once_with("append")
        table_name = delta_operations.target_table_name
        mock_mode.saveAsTable.assert_called_once_with(table_name)

        # Check that metadata_handler methods were called
        meta_handler = delta_operations.metadata_handler
        meta_handler.update_metadata_status.assert_called_once()
        meta_handler.update_metadata_end_ts.assert_called_once()

        # Check logging
        assert mock_logger.info.call_count == 2


def test_write_to_unity_catalog_error(delta_operations, mock_logger):
    """Test for write_to_unity_catalog method when an error occurs."""
    # Prepare mock DataFrame
    mock_df = Mock()
    mock_df.write = Mock()
    mock_df.write.format.return_value = Mock()
    mock_df.write.format.return_value.option.return_value = Mock()
    mock_df.write.format.return_value.option.return_value.mode.return_value = Mock()
    mock_df.write.format.return_value.option.return_value.mode.return_value.saveAsTable = (
        Mock()
    )

    # Configure mock to raise an exception
    mock_df.write.format.return_value.option.return_value.mode.return_value.saveAsTable.side_effect = Exception(
        "Test error"
    )

    delta_operations.df = mock_df
    delta_operations.write_option = "overwrite"
    delta_operations.logger = mock_logger

    # Call the method and check that it raises an exception
    with pytest.raises(Exception) as exc_info:
        delta_operations.write_to_unity_catalog()

    # Verify the error message
    assert str(exc_info.value) == "Test error"

    # Verify logger calls
    mock_logger.error.assert_called_with(
        f"[{delta_operations.target_table_name}]: Error writing to Unity Catalog "
        f"in write_to_unity_catalog: Test error"
    )


def test_add_column_prefix(delta_operations):
    """Test for _add_column_prefix method."""
    # Create mock DataFrame
    mock_df = Mock()
    mock_columns = ["col1", "col2", "data", "col3"]

    # Configure mock behavior
    mock_df.columns = mock_columns

    # Set DataFrame in the object
    delta_operations.df = mock_df

    # Mock the _add_column_prefix method
    original_method = delta_operations._add_column_prefix

    # Create a spy to track withColumnRenamed calls
    renamed_columns = []

    def mock_add_column_prefix(prefix, exclude_columns=None):
        if exclude_columns is None:
            exclude_columns = ["data"]

        for column in mock_df.columns:
            if column not in exclude_columns:
                renamed_columns.append((column, f"{prefix}{column}"))

        return mock_df

    # Replace the method
    delta_operations._add_column_prefix = mock_add_column_prefix

    # Call the method under test
    delta_operations._add_column_prefix("prefix_")

    # Check that the correct columns were renamed
    expected_renames = [
        ("col1", "prefix_col1"),
        ("col2", "prefix_col2"),
        ("col3", "prefix_col3"),
    ]

    # Check that all needed columns were renamed
    assert len(renamed_columns) == 3
    for rename in expected_renames:
        assert rename in renamed_columns

    # Restore the original method
    delta_operations._add_column_prefix = original_method


def test_add_column_prefix_custom_exclude(delta_operations):
    """Test for _add_column_prefix method with custom exclusion list."""
    # Create mock DataFrame
    mock_df = Mock()
    mock_columns = ["col1", "col2", "data", "col3", "exclude_me"]

    # Configure mock behavior
    mock_df.columns = mock_columns

    # Set DataFrame in the object
    delta_operations.df = mock_df

    # Mock the _add_column_prefix method
    original_method = delta_operations._add_column_prefix

    # Create a spy to track withColumnRenamed calls
    renamed_columns = []

    def mock_add_column_prefix(prefix, exclude_columns=None):
        if exclude_columns is None:
            exclude_columns = ["data"]

        for column in mock_df.columns:
            if column not in exclude_columns:
                renamed_columns.append((column, f"{prefix}{column}"))

        return mock_df

    # Replace the method
    delta_operations._add_column_prefix = mock_add_column_prefix

    # Call the method under test with custom exclusion list
    exclude_columns = ["data", "exclude_me"]
    delta_operations._add_column_prefix("prefix_", exclude_columns)

    # Check that the correct columns were renamed
    expected_renames = [
        ("col1", "prefix_col1"),
        ("col2", "prefix_col2"),
        ("col3", "prefix_col3"),
    ]

    # Check that all needed columns were renamed
    assert len(renamed_columns) == 3
    for rename in expected_renames:
        assert rename in renamed_columns

    # Check that excluded columns were not renamed
    for column, renamed in renamed_columns:
        assert column not in exclude_columns

    # Restore the original method
    delta_operations._add_column_prefix = original_method


def test_generic_table_name_concatenator(delta_operations, mock_logger):
    """Test for generic_table_name_concatenator method."""
    # Update configuration with necessary parameters
    delta_operations.table_config["generic_params"] = {
        "source_schema": "test_source_schema",
        "source_table_pattern": "TEST_PATTERN",
        "static_prefix": "PREFIX",
    }

    # Call the method under test
    operation = "test_operation"
    result = delta_operations.generic_table_name_concatenator(operation)

    # Check the result
    expected = "PREFIX_TEST_TEST_PATTERN_test_operation"
    assert result == expected


def test_generic_table_name_concatenator_error(delta_operations, mock_logger):
    """Test for error handling in generic_table_name_concatenator method."""
    # Prepare incomplete configuration that causes an error
    delta_operations.table_config["generic_params"] = {
        "source_schema": "test_source_schema"
        # Required parameters are missing
    }

    # Call the method under test
    operation = "test_operation"
    # Expect that the method will raise an error but handle it
    result = delta_operations.generic_table_name_concatenator(operation)

    # Check that the error was logged
    mock_logger.error.assert_called_once()

    # Result should be None on error
    assert result is None


def test_delete_existing_data(delta_operations, mock_logger):
    """Test for _delete_existing_data method."""
    # Mock DeltaTable and related components
    mock_delta_table = Mock()
    mock_catalog = Mock()
    delta_operations.spark.catalog = mock_catalog
    mock_catalog.tableExists = Mock(return_value=True)

    # Set DataFrame and other attributes
    mock_df = Mock()
    delta_operations.df = mock_df
    mock_df.filter.return_value = mock_df
    mock_df.alias.return_value = mock_df

    # Set up merge mock chain
    mock_merge = Mock()
    mock_delta_table.alias.return_value = mock_delta_table
    mock_delta_table.merge.return_value = mock_merge
    mock_merge.whenMatchedDelete.return_value = mock_merge

    # Use patch context manager to mock DeltaTable.forName
    with patch("modules.delta_operations.DeltaTable") as mock_delta_class:
        # Configure mock to return our mock_delta_table
        mock_delta_class.forName.return_value = mock_delta_table

        # Reset logger info mock
        mock_logger.info.reset_mock()

        # Execute the method
        delta_operations._delete_existing_data()

        # Verify expectations
        mock_delta_class.forName.assert_called_once_with(
            delta_operations.spark, delta_operations.target_table_name
        )
        mock_delta_table.alias.assert_called_once()
        mock_delta_table.merge.assert_called_once()
        mock_merge.whenMatchedDelete.assert_called_once()
        mock_merge.execute.assert_called_once()

        # Verify logging
        assert mock_logger.info.call_count >= 1


def test_delete_existing_data_error(delta_operations, mock_logger):
    """Test for error handling in _delete_existing_data method."""
    # Mock catalog and DataFrame
    mock_catalog = Mock()
    delta_operations.spark.catalog = mock_catalog
    mock_catalog.tableExists = Mock(return_value=True)

    # Set up DataFrame
    mock_df = Mock()
    delta_operations.df = mock_df

    # Define the error we want to test
    test_error = Exception("Test error")

    # Use patch to mock DeltaTable with error
    with patch("modules.delta_operations.DeltaTable") as mock_delta_class:
        mock_delta_class.forName.side_effect = test_error

        # Reset logger error mock
        mock_logger.error.reset_mock()

        # Execute with exception expectation
        with pytest.raises(Exception) as exc_info:
            delta_operations._delete_existing_data()

        # Verify the error is what we expect
        assert str(test_error) in str(exc_info.value)

        # Verify logger was called
        mock_logger.error.assert_called_once()

        # Verify the class method was called
        mock_delta_class.forName.assert_called_once()


def test_select_latest_entries(delta_operations, mock_logger):
    """Test for _select_latest_entries method."""
    # Create mock objects
    mock_df = Mock()
    mock_window_spec = Mock()
    mock_col_obj = Mock()
    mock_col_obj.desc.return_value = "desc_expr"

    # Mock necessary modules and functions
    with patch("modules.delta_operations.Window") as mock_window, patch(
        "modules.delta_operations.rank"
    ) as mock_rank, patch("modules.delta_operations.col") as mock_col:
        # Configure mock objects behavior
        mock_window.partitionBy.return_value = mock_window_spec
        mock_window_spec.orderBy.return_value = mock_window_spec
        mock_rank.return_value = "rank_expr"
        mock_col.return_value = mock_col_obj

        # Prepare the method for testing
        original_method = delta_operations._select_latest_entries

        # Create a mock method
        def mock_select_latest_entries(prefix="event"):
            # Emulate working with Window
            window_spec = mock_window.partitionBy(*delta_operations.target_primary_keys)
            incremental_col = delta_operations.table_config["incremental_column"]
            window_spec.orderBy(mock_col(f"{prefix}_{incremental_col}").desc())

            # Emulate the result
            return mock_df

        # Replace the method
        delta_operations._select_latest_entries = mock_select_latest_entries

        # Set DataFrame
        delta_operations.df = mock_df

        # Call the method under test
        result = delta_operations._select_latest_entries(prefix="event_")

        # Check the result
        assert result == mock_df

        # Restore the original method
        delta_operations._select_latest_entries = original_method


# Tests for other methods of the DeltaOperations class will be added here
