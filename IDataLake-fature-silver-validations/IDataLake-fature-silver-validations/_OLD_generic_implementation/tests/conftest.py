"""Test configuration and fixtures for e2e-data-products tests.

This module contains pytest fixtures and configuration for testing the e2e-data-products package,
including mocks for Databricks runtime and workspace client.
"""

import sys
from unittest.mock import MagicMock

import pytest
from pyspark.sql import Row

# Mock dbutils first
mock_dbutils = MagicMock()
mock_dbutils.secrets = MagicMock()
mock_dbutils.secrets.get = MagicMock(return_value="mock_secret")
mock_dbutils.fs = MagicMock()
mock_dbutils.fs.ls = MagicMock(return_value=[])
mock_dbutils.fs.mkdirs = MagicMock(return_value=True)
mock_dbutils.fs.rm = MagicMock(return_value=True)


# Mock UserNamespaceInitializer
class MockUserNamespaceInitializer:
    """Mock class for Databricks UserNamespaceInitializer.

    This class simulates the behavior of Databricks UserNamespaceInitializer
    for testing purposes.
    """

    _instance = None

    def __init__(self):
        """Initialize the mock namespace with test globals."""
        self.namespace_globals = {
            "dbutils": mock_dbutils,
            "display": MagicMock(),
            "spark": MagicMock(),
        }

    @classmethod
    def getOrCreate(cls):
        """Get or create the singleton instance of the mock initializer."""
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def get_namespace_globals(self):
        """Return the mock namespace globals dictionary."""
        return self.namespace_globals


# Create mock dbruntime module
mock_dbruntime = MagicMock()
mock_dbruntime.UserNamespaceInitializer = MockUserNamespaceInitializer
sys.modules["dbruntime"] = mock_dbruntime


@pytest.fixture(autouse=True)
def mock_databricks_sdk(monkeypatch):
    """Fixture to mock Databricks SDK and runtime environment.

    This fixture sets up mocks for the Databricks workspace client and dbutils
    to simulate the Databricks runtime environment in tests.
    """
    # Mock Databricks workspace client first
    mock_workspace = MagicMock()
    mock_workspace.config.host = "mock_host"
    mock_workspace.config.token = "mock_token"
    mock_workspace.config.workspace_id = "mock_workspace_id"
    mock_workspace.config.cluster_id = "mock_cluster_id"
    mock_workspace.config.warehouse_id = "mock_warehouse_id"

    # Mock the WorkspaceClient constructor
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda: mock_workspace)

    # Mock dbutils for Databricks environment
    mock_dbutils = MagicMock()
    mock_dbutils.secrets.get.return_value = "mock_secret"
    mock_dbutils.fs.ls.return_value = []
    mock_dbutils.fs.mkdirs.return_value = None
    mock_dbutils.fs.rm.return_value = None

    monkeypatch.setattr("databricks.sdk.runtime.dbutils", mock_dbutils)

    # Reset MockUserNamespaceInitializer singleton for each test
    MockUserNamespaceInitializer._instance = None

    return mock_workspace


# Add common fixtures for MetadataManager testing
@pytest.fixture
def mock_delta_table():
    """Create a mock DeltaTable for testing."""
    delta_table = MagicMock()
    delta_table.update = MagicMock()
    return delta_table


@pytest.fixture
def mock_df():
    """Create a mock DataFrame for testing."""
    df = MagicMock()
    df_writer = MagicMock()
    df.write = df_writer
    df_writer.format.return_value = df_writer
    df_writer.mode.return_value = df_writer
    df.collect.return_value = []
    return df


# Create a stub for DeltaTable import
class MockDeltaTable:
    """Mock DeltaTable class for testing."""

    @staticmethod
    def forName(spark, table_name):
        """Mock forName method."""
        delta_table = MagicMock()
        delta_table.update = MagicMock()
        return delta_table


# Add patch for delta.tables module
@pytest.fixture(autouse=True)
def mock_delta_tables():
    """Mock delta.tables module."""
    # Create mock for delta.tables module
    mock_delta_module = MagicMock()
    mock_delta_module.DeltaTable = MockDeltaTable

    # Save the original module if it exists
    original_module = sys.modules.get("delta.tables", None)

    # Set our mock
    sys.modules["delta.tables"] = mock_delta_module

    # Restore the original module after the test
    yield mock_delta_module

    if original_module:
        sys.modules["delta.tables"] = original_module
    else:
        del sys.modules["delta.tables"]


# Add fixture for creating mock specifications for SQL types
@pytest.fixture(autouse=True)
def mock_sql_types():
    """Mock pyspark.sql.types module."""
    # Create mocks for SQL types
    mock_string_type = MagicMock()
    mock_string_type.simpleString.return_value = "string"

    mock_integer_type = MagicMock()
    mock_integer_type.simpleString.return_value = "integer"

    mock_timestamp_type = MagicMock()
    mock_timestamp_type.simpleString.return_value = "timestamp"

    # Create mocks for type classes
    mock_StringType = MagicMock(return_value=mock_string_type)
    mock_IntegerType = MagicMock(return_value=mock_integer_type)
    mock_TimestampType = MagicMock(return_value=mock_timestamp_type)

    # Create mock module
    mock_types_module = MagicMock()
    mock_types_module.StringType = mock_StringType
    mock_types_module.IntegerType = mock_IntegerType
    mock_types_module.TimestampType = mock_TimestampType

    # Save the original module if it exists
    original_module = sys.modules.get("pyspark.sql.types", None)

    # Set our mock
    sys.modules["pyspark.sql.types"] = mock_types_module

    # Restore the original module after the test
    yield mock_types_module

    if original_module:
        sys.modules["pyspark.sql.types"] = original_module
    else:
        # Don't delete as it may affect other tests
        pass


# Add fixture for properly configuring mock_spark.createDataFrame
@pytest.fixture
def mock_spark_with_dataframe(mock_df):
    """Create a mock SparkSession with proper createDataFrame method."""
    mock_spark = MagicMock()
    mock_spark.createDataFrame.return_value = mock_df
    mock_spark.sql.return_value = mock_df

    # Add catalog
    mock_catalog = MagicMock()
    mock_spark.catalog = mock_catalog

    # For HighWaterMark tests
    row_with_mark = Row(latest_highwater_mark="2024-01-01")
    mock_df_with_mark = MagicMock()
    mock_df_with_mark.collect.return_value = [row_with_mark]

    # For sql calls
    def mock_sql_func(query):
        if "highwater_mark" in query:
            return mock_df_with_mark
        return mock_df

    mock_spark.sql = MagicMock(side_effect=mock_sql_func)

    return mock_spark


# Add common mocks for MetadataManager and DeltaLogManager
class MetadataManagerMock:
    """Mock implementation of MetadataManager for testing."""

    def __init__(
        self,
        spark,
        logger,
        load_type,
        target_system,
        target_table_name,
        metadata_table_name,
        schema_path,
    ):
        """Initialize the mock manager."""
        self.spark = spark
        self.logger = logger
        self.load_type = load_type
        self.target_system = target_system
        self.target_table_name = target_table_name
        self.metadata_table_name = metadata_table_name
        self.metadata_table = MagicMock()

    def insert_metadata(
        self,
        job_run_id,
        source_table_name,
        operation="insert",
        operation_pattern=None,
        version="",
    ):
        """Mock insert_metadata method."""
        self.logger.info(f"[{self.target_table_name}]: Inserting metadata")
        # Create DataFrame and call write.format().mode()
        df = self.spark.createDataFrame(
            [
                {
                    "job_run_id": job_run_id,
                    "source_table_name": source_table_name,
                    "operation": operation,
                }
            ]
        )
        df.write.format("delta").mode("append").saveAsTable(self.metadata_table_name)
        return None

    def update_metadata_status(self, job_run_id, job_status="COMPLETED"):
        """Mock update_metadata_status method."""
        self.logger.info(f"[{self.target_table_name}]: Updating metadata")
        self.metadata_table.update()
        return None

    def update_metadata_end_ts(self, job_run_id):
        """Mock update_metadata_end_ts method."""
        self.logger.info(f"[{self.target_table_name}]: Updating metadata end_ts")
        self.metadata_table.update()
        return None

    def update_metadata_highwater_mark(
        self, job_run_id, source_table_name, highwater_mark
    ):
        """Mock update_metadata_highwater_mark method."""
        self.logger.info(
            f"[{self.target_table_name}]: Updating metadata highwater mark"
        )
        self.metadata_table.update()
        return None

    def get_highwater_mark(self, source_table_name):
        """Mock get_highwater_mark method."""
        query = f"SELECT MAX(highwater_mark) as latest_highwater_mark FROM {self.metadata_table_name}"
        result_df = self.spark.sql(query)
        if not result_df.collect():
            return "0"
        return result_df.collect()[0]["latest_highwater_mark"]

    def get_table_metadata(self, table_name):
        """Mock get_table_metadata method."""
        self.logger.info(f"[{self.target_table_name}]: Getting table metadata")
        return {}

    def _load_schema(self, schema_path):
        """Mock _load_schema method."""
        return {
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "name", "type": "string"},
            ]
        }


class DeltaLogManagerMock:
    """Mock implementation of DeltaLogManager for testing."""

    def __init__(self):
        """Initialize the mock manager."""
        self.logger = MagicMock()
        self.sql_executor = MagicMock()

    def get_current_version(self, table_name):
        """Mock get_current_version method."""
        return 99

    def set_new_version(self, table_name, version):
        """Mock set_new_version method."""
        return version
