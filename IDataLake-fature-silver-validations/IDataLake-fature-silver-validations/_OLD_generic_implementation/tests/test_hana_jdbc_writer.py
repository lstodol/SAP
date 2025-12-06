"""Unit tests for the HANA JDBC writer module.

This module contains tests for JDBC connection handling and data writing
operations to SAP HANA database.
"""

from unittest.mock import MagicMock

import pytest
from pyspark.sql import DataFrame

from hana_connector.low_level_connectors import HanaJdbcWriter


@pytest.fixture
def mock_spark_df():
    """
    Creates a mock Spark DataFrame for testing.
    """
    return MagicMock(spec=DataFrame)


@pytest.fixture
def mock_writer():
    """
    Creates an instance of HanaJdbcWriter with test data.
    """
    writer = HanaJdbcWriter(
        spark=None,
        host="test_host",
        port=12345,
        user="test_user",
        password="test_password",
        driver="com.sap.db.jdbc.Driver",
    )
    return writer


def test_initialization(mock_writer):
    """
    Tests the proper initialization of HanaJdbcWriter.
    """
    assert mock_writer.host == "test_host"
    assert mock_writer.port == 12345
    assert mock_writer.user == "test_user"
    assert mock_writer.password == "test_password"
    assert mock_writer.driver == "com.sap.db.jdbc.Driver"
    assert mock_writer.jdbc_url == "jdbc:sap://test_host:12345"
