"""Tests for the spark_utils module."""

import sys
from unittest.mock import Mock, patch

import pytest

# Mock the entire pyspark module
sys.modules["pyspark"] = Mock()
sys.modules["pyspark.sql"] = Mock()
sys.modules["pyspark.dbutils"] = Mock()
sys.modules["IPython"] = Mock()


@pytest.fixture
def mock_spark():
    """Fixture for mock Spark session."""
    mock = Mock()
    mock.conf = Mock()
    mock.conf.set = Mock()
    return mock


@pytest.fixture
def mock_logger():
    """Fixture for mock logger."""
    mock = Mock()
    mock.info = Mock()
    mock.error = Mock()
    return mock


@pytest.fixture
def mock_dbutils():
    """Fixture for mock DBUtils."""
    return Mock()


@pytest.mark.skip(reason="Running tests individually but not in batch")
def test_get_spark_session():
    """Test successful creation of Spark session."""
    with patch("modules.spark_utils.SparkSession") as mock_spark_session:
        # Setting up necessary mocks
        mock_builder = Mock()
        mock_session = Mock()

        mock_builder.config.return_value = mock_builder
        mock_builder.appName.return_value = mock_builder
        mock_builder.getOrCreate.return_value = mock_session

        # Assigning builder as an attribute
        mock_spark_session.builder = mock_builder

        # Importing SparkUtils inside the test
        from modules.spark_utils import SparkUtils

        # Running the method being tested
        result = SparkUtils.get_spark_session()

        # Checking that all expected methods were called
        mock_builder.config.assert_called_once_with("spark.jars", "ngdbc-2.22.12.jar")
        mock_builder.appName.assert_called_once_with("E2EDP Pipeline")
        mock_builder.getOrCreate.assert_called_once()

        # Checking the result
        assert result == mock_session


@pytest.mark.skip(reason="Running tests individually but not in batch")
def test_set_access_scope_success(mock_spark, mock_logger, mock_dbutils):
    """Test successful setting of access scope."""
    # Setting up mocks
    mock_dbutils_instance = Mock()
    mock_dbutils.return_value = mock_dbutils_instance
    mock_dbutils_instance.secrets.get.side_effect = ["secret_value", "id_value"]

    # Preparing test parameters
    table_name = "test_table"
    az_storage = "test_storage"
    sc_scope = "test_scope"
    sc_secret = "test_secret"
    sc_id = "test_id"

    with patch("modules.spark_utils.DBUtils", mock_dbutils):
        # Importing SparkUtils inside the patch
        from modules.spark_utils import SparkUtils

        # Running the method being tested
        SparkUtils.set_access_scope(
            mock_spark, mock_logger, table_name, az_storage, sc_scope, sc_secret, sc_id
        )

        # Checking the calls
        mock_logger.info.assert_called_once_with(
            f"[{table_name}]: Setting access scope for {az_storage} using {sc_scope}"
        )
        assert mock_dbutils_instance.secrets.get.call_count == 2
        mock_dbutils_instance.secrets.get.assert_any_call(scope=sc_scope, key=sc_secret)
        mock_dbutils_instance.secrets.get.assert_any_call(scope=sc_scope, key=sc_id)
        assert mock_spark.conf.set.call_count == 6


@pytest.mark.skip(reason="Running tests individually but not in batch")
def test_set_access_scope_error(mock_spark, mock_logger, mock_dbutils):
    """Test error handling in set_access_scope."""
    # Setting up mocks
    mock_dbutils_instance = Mock()
    mock_dbutils.return_value = mock_dbutils_instance
    mock_dbutils_instance.secrets.get.side_effect = Exception("Secret error")

    # Preparing test parameters
    table_name = "test_table"
    az_storage = "test_storage"
    sc_scope = "test_scope"
    sc_secret = "test_secret"
    sc_id = "test_id"

    with patch("modules.spark_utils.DBUtils", mock_dbutils):
        # Importing SparkUtils inside the patch
        from modules.spark_utils import SparkUtils

        # Running the test with exception expectation
        with pytest.raises(Exception) as exc_info:
            SparkUtils.set_access_scope(
                mock_spark,
                mock_logger,
                table_name,
                az_storage,
                sc_scope,
                sc_secret,
                sc_id,
            )

        # Checking the error message
        assert str(exc_info.value) == "Secret error"
        mock_logger.error.assert_called_once_with(
            "An error occurred in set_access_scope: Secret error"
        )
