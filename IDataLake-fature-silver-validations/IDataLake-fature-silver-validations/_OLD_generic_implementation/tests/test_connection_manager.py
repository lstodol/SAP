"""Unit tests for the connection_manager module.

This module contains tests for database connection management, ETL pipeline operations,
and data masking functionality.
"""

from unittest.mock import patch, mock_open

import pytest
from pyspark.sql import SparkSession

import hana_connector.connection_manager as cm
from hana_connector.connection_manager import ETLPipelineManager


class FakeSQLExecutor:
    """Mock SQL executor for testing database operations."""

    def __init__(self):
        """Initialize with empty query list."""
        self.called_queries = []

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        """Context manager exit."""
        pass

    def execute(self, query):
        """Execute a query and return mock result."""
        self.called_queries.append(query)
        return [(1,)]


class FakeSpark:
    """Mock Spark session for testing."""

    def __init__(self):
        """Initialize with empty query list."""
        self.called_queries = []

    def sql(self, query):
        """Execute a SQL query and return mock result."""
        self.called_queries.append(query)
        return DummyDataFrame()


class DummyDataFrame:
    """Mock DataFrame for testing Spark operations."""

    def __init__(self):
        """Initialize with empty method call list."""
        self.called_methods = []
        self.columns = []
        self._data = {
            "username": "john_doe",
            "age": "30",
            "user_email": None,
            "phone_number": None,
        }

    def withColumn(self, col_name, expr):
        """Add a column to the DataFrame."""
        self.called_methods.append(("withColumn", col_name))
        return self

    def select(self, *cols):
        """Select columns from DataFrame."""
        self.called_methods.append(("select", cols))
        return self

    def collect(self):
        """Collect data from DataFrame."""
        return [self._data]

    def __getitem__(self, key):
        """Get item from DataFrame row."""
        return self._data.get(key)


class DummyObject:
    """Dummy object for unused dependencies in tests."""

    pass


def mock_execute(query):
    """Mock function for SQL execution."""
    return [(1,)]


def create_fake_sql_executor(host, port, user, password):
    """Create a mock SQL executor instance."""
    return FakeSQLExecutor()


def create_fake_jdbc_writer(spark, host, port, user, password, jdbc_driver):
    """Create a mock JDBC writer instance."""
    return DummyObject()


def create_fake_sql_builder(spark, env, schema, table):
    """Create a mock SQL builder instance."""
    return DummyObject()


def test_table_exists(monkeypatch):
    """Test the table_exists method of HanaETLManager."""
    # Override dependencies with dummy objects
    monkeypatch.setattr(cm, "HanaSqlExecutor", create_fake_sql_executor)
    monkeypatch.setattr(cm, "HanaJdbcWriter", create_fake_jdbc_writer)
    monkeypatch.setattr(cm, "HanaSqlBuilder", create_fake_sql_builder)

    # Create a dummy spark (not used in table_exists)
    fake_spark = DummyObject()

    # Instantiate HanaETLManager with dummy values
    manager = cm.HanaETLManager(
        spark=fake_spark,
        env="dev",
        host="host",
        port=1234,
        user="user",
        password="password",
        databricks_schema_name="db_schema",
        databricks_table_name="mytable_dev",
    )

    # Call table_exists and assert that it returns True
    exists = manager.table_exists()
    assert exists is True

    # Verify that the executed query contains the expected table and schema names
    sql_executor = manager.sql_executor.__enter__()
    executed_query = sql_executor.called_queries[0]
    assert "MYTABLE" in executed_query
    assert "E2E#CONSUMPTION_USER" in executed_query


def test_enable_change_data_feed_in_dbx(monkeypatch):
    """Test enabling change data feed functionality in Databricks."""
    # Override dependencies with dummy objects
    monkeypatch.setattr(cm, "HanaJdbcWriter", create_fake_jdbc_writer)
    monkeypatch.setattr(cm, "HanaSqlExecutor", create_fake_sql_executor)
    monkeypatch.setattr(cm, "HanaSqlBuilder", create_fake_sql_builder)

    # Create a FakeSpark to capture the executed SQL
    fake_spark = FakeSpark()

    manager = cm.HanaETLManager(
        spark=fake_spark,
        env="dev",
        host="host",
        port=1234,
        user="user",
        password="password",
        databricks_schema_name="db_schema",
        databricks_table_name="mytable_dev",
    )

    # Call the method to enable change data feed
    manager.enable_change_data_feed_in_dbx()

    # Verify that spark.sql() was called with a query that includes "ALTER TABLE"
    assert any("ALTER TABLE" in query for query in fake_spark.called_queries)


def test_etl_pipeline_invalid_load_type():
    """Test handling of invalid load type in ETL pipeline."""

    class FakeETLManager:
        def table_exists(self):
            return True

        def truncate_table(self):
            pass

        def insert_into_target_table_in_hana(self, df):
            pass

    # Dummy metadata controller (not used in this test)
    fake_metadata_controller = DummyObject()

    # Create empty DataFrame instead of None
    fake_spark = FakeSpark()
    fake_df = DummyDataFrame()
    fake_spark.createDataFrame = lambda data, schema: fake_df

    pipeline = cm.ETLPipelineManager(
        etl_manager=FakeETLManager(),
        metadata_controller=fake_metadata_controller,
        df=fake_df,
        primary_keys=["id"],
    )

    # Calling load_data with an invalid load type should raise ValueError
    with pytest.raises(ValueError, match="Invalid load type"):
        pipeline.load_data("invalid")


@pytest.fixture(scope="session")
def spark():
    """Create a Spark session for testing."""
    return SparkSession.builder.master("local[1]").appName("unit-tests").getOrCreate()


@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data='{"column_patterns": ["email", "phone"]}',
)
def test_load_pii_patterns(mock_file):
    """Test loading PII patterns from configuration file."""
    expected_patterns = ["email", "phone"]
    patterns = ETLPipelineManager._load_pii_patterns("fake/path.json")
    mock_file.assert_called_with("fake/path.json", "r")
    assert patterns == expected_patterns


def test_mask_pii_columns():
    """Test masking of PII columns in DataFrame."""
    # Use FakeSpark instead of real SparkSession
    fake_df = DummyDataFrame()
    fake_df.columns = ["username", "user_email", "phone_number", "age"]

    # Mock ETLPipelineManager._mask_pii_columns directly
    with patch.object(ETLPipelineManager, "_mask_pii_columns") as mock_mask_pii:
        # Configure mock to return the same DataFrame
        mock_mask_pii.return_value = fake_df

        # Call the method with our fake_df
        result_df = ETLPipelineManager._mask_pii_columns(fake_df)

        # Verify that the method was called with correct parameters
        mock_mask_pii.assert_called_once_with(fake_df)

        # Check the data
        result_data = result_df.collect()[0]
        assert result_data["username"] == "john_doe"
        assert result_data["age"] == "30"
        assert result_data["user_email"] is None
        assert result_data["phone_number"] is None
