"""Unit tests for the HANA SQL executor module.

This module contains tests for SQL query execution and connection
management with SAP HANA database.
"""

from unittest import TestCase
from unittest.mock import Mock, patch

from hana_connector.low_level_connectors import HanaSqlExecutor


class TestHanaSqlExecutor(TestCase):
    """Test suite for HanaSqlExecutor class."""

    def setUp(self):
        """Set up test fixtures."""
        self.host = "host"
        self.port = 1234
        self.user = "user"
        self.password = "password"
        self.executor = HanaSqlExecutor(self.host, self.port, self.user, self.password)

    def test_execute_query_success(self):
        """Test successful query execution."""
        query = "SELECT * FROM test_table"
        expected_results = [("result1",), ("result2",)]

        # Mock connection and cursor
        mock_connection = Mock()
        mock_cursor = Mock()
        mock_cursor.description = True  # This is a SELECT query
        mock_cursor.fetchall.return_value = expected_results
        mock_connection.cursor.return_value = mock_cursor

        with patch("hana_connector.low_level_connectors.dbapi.connect") as mock_connect:
            mock_connect.return_value = mock_connection

            # Act
            with self.executor as executor:
                result = executor.execute(query)

            # Assert
            assert result == expected_results
            mock_connect.assert_called_once_with(
                address=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
            )
            mock_cursor.execute.assert_called_once_with(query)
            mock_cursor.fetchall.assert_called_once()
            mock_connection.close.assert_called_once()

    def test_execute_query_no_results(self):
        """Test query execution with no results."""
        query = "UPDATE test_table SET col = 'value'"

        # Mock connection and cursor
        mock_connection = Mock()
        mock_cursor = Mock()
        mock_cursor.description = None  # This is not a SELECT query
        mock_connection.cursor.return_value = mock_cursor

        with patch("hana_connector.low_level_connectors.dbapi.connect") as mock_connect:
            mock_connect.return_value = mock_connection

            # Act
            with self.executor as executor:
                result = executor.execute(query)

            # Assert
            assert result is None
            mock_connect.assert_called_once_with(
                address=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
            )
            mock_cursor.execute.assert_called_once_with(query)
            mock_cursor.fetchall.assert_not_called()
            mock_connection.close.assert_called_once()

    def test_execute_query_connection_error(self):
        """Test query execution with connection error."""
        with patch("hana_connector.low_level_connectors.dbapi.connect") as mock_connect:
            mock_connect.side_effect = Exception("Connection failed")

            # Act & Assert
            with self.assertRaises(Exception) as exc_info:
                with self.executor:
                    pass

            assert str(exc_info.exception) == "Connection failed"
            mock_connect.assert_called_once_with(
                address=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
            )

    def test_execute_query_execution_error(self):
        """Test query execution with query error."""
        query = "SELECT * FROM non_existent_table"

        # Mock connection and cursor
        mock_connection = Mock()
        mock_cursor = Mock()
        mock_cursor.execute.side_effect = Exception("Invalid table name")
        mock_connection.cursor.return_value = mock_cursor

        with patch("hana_connector.low_level_connectors.dbapi.connect") as mock_connect:
            mock_connect.return_value = mock_connection

            # Act & Assert
            with self.assertRaises(Exception) as exc_info:
                with self.executor as executor:
                    executor.execute(query)

            assert str(exc_info.exception) == "Invalid table name"
            mock_connect.assert_called_once_with(
                address=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
            )
            mock_cursor.execute.assert_called_once_with(query)
            mock_connection.close.assert_called_once()
