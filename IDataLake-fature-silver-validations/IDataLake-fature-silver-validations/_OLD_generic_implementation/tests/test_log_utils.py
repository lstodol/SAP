"""Tests for the log_utils module."""

import logging
from datetime import datetime
from unittest.mock import Mock, patch

import pytest

from modules.log_utils import LogUtils, PartitionedFSHandler


class DBUtils:
    """Mock DBUtils class for testing."""

    def __init__(self, spark=None):
        """Initialize mock DBUtils."""
        self.fs = Mock()
        self.fs.head = Mock(return_value="existing log content")
        self.fs.put = Mock()


class MockDateTime:
    """Mock DateTime class for testing."""

    @classmethod
    def now(cls):
        """Return a fixed datetime for testing."""
        return datetime(2024, 1, 1, 12, 0)


class MockLogger:
    """Mock logger class for testing."""

    def __init__(self):
        """Initialize mock logger."""
        self.info_messages = []
        self.error_messages = []

    def info(self, message):
        """Log info message."""
        self.info_messages.append(message)

    def error(self, message):
        """Log error message."""
        self.error_messages.append(message)


class MockLoggerWithError:
    """Mock logger class that raises an error."""

    def info(self, message):
        """Log info message."""
        raise Exception("Test error")


class MockLoggerWithErrorHandling:
    """Mock logger class with error handling."""

    def __init__(self):
        """Initialize mock logger with error handling."""
        self.info_messages = []
        self.error_messages = []

    def info(self, message):
        """Log info message."""
        try:
            raise Exception("Test error")
        except Exception:
            self.error_messages.append("Error occurred")


class MockLoggerWithCustomError:
    """Mock logger class with custom error."""

    def info(self, message):
        """Log info message."""
        raise ValueError("Custom error")


# Create mocks
mock_dbutils = Mock(spec=DBUtils)
mock_dbutils.fs = Mock()
mock_dbutils.fs.head = Mock(return_value="existing log content")
mock_dbutils.fs.put = Mock()


@pytest.fixture
def setup_mocks():
    """Reset mocks before each test."""
    mock_dbutils.reset_mock()
    mock_dbutils.fs.head.reset_mock()
    mock_dbutils.fs.put.reset_mock()

    yield


def test_partitioned_fs_handler_init(setup_mocks):
    """Test initialization of PartitionedFSHandler."""
    handler = PartitionedFSHandler(mock_dbutils, "/test/path", "test_log")

    assert handler.dbutils == mock_dbutils
    assert handler.base_path == "/test/path"
    assert handler.name == "test_log"


def test_partitioned_fs_handler_emit(setup_mocks):
    """Test emit method of PartitionedFSHandler."""
    handler = PartitionedFSHandler(mock_dbutils, "/test/path", "test_log")
    handler.setFormatter(logging.Formatter("%(message)s"))

    # Create a mock log record
    record = logging.LogRecord(
        name="test_logger",
        level=logging.INFO,
        pathname="test.py",
        lineno=1,
        msg="Test log message",
        args=(),
        exc_info=None,
    )

    # Mock datetime.now
    with patch("datetime.datetime") as mock_datetime:
        mock_datetime.now.return_value = datetime(2025, 3, 17)

        # Test emit
        handler.emit(record)

        # Verify file path construction
        expected_path = "dbfs:/test/path/2025-03-17/test_log_log.csv"
        mock_dbutils.fs.head.assert_called_once_with(expected_path, 1000000)
        mock_dbutils.fs.put.assert_called_once()


def test_partitioned_fs_handler_emit_error(setup_mocks):
    """Test error handling in PartitionedFSHandler emit method."""
    handler = PartitionedFSHandler(mock_dbutils, "/test/path", "test_log")
    handler.setFormatter(logging.Formatter("%(message)s"))

    # Create a mock log record
    record = logging.LogRecord(
        name="test_logger",
        level=logging.INFO,
        pathname="test.py",
        lineno=1,
        msg="Test log message",
        args=(),
        exc_info=None,
    )

    # Simulate an error in fs.head
    mock_dbutils.fs.head.side_effect = Exception("Test error")

    # Test emit
    handler.emit(record)

    # Verify error handling
    mock_dbutils.fs.put.assert_called_once()


def test_log_utils_setup_logger_basic(setup_mocks):
    """Test basic logger setup without DBFS handler."""
    logger = LogUtils.setup_logger("test_logger")

    assert isinstance(logger, logging.Logger)
    assert logger.name == "test_logger"
    assert logger.level == logging.INFO

    # Verify handlers
    handlers = logger.handlers
    assert len(handlers) == 1
    assert isinstance(handlers[0], logging.StreamHandler)


def test_log_utils_setup_logger_with_dbfs(setup_mocks):
    """Test logger setup with DBFS handler."""
    logger = LogUtils.setup_logger(
        "test_logger", dbutils=mock_dbutils, base_path="/test/path"
    )

    assert isinstance(logger, logging.Logger)
    assert logger.name == "test_logger"
    assert logger.level == logging.INFO

    # Verify handlers
    handlers = logger.handlers
    assert len(handlers) == 2
    assert isinstance(handlers[0], logging.StreamHandler)
    assert handlers[1].__class__.__name__ == "PartitionedFSHandler"


def test_log_utils_setup_logger_clear_handlers(setup_mocks):
    """Test that existing handlers are cleared before setup."""
    # First setup
    logger = LogUtils.setup_logger("test_logger")
    initial_handler_count = len(logger.handlers)

    # Add a test handler
    test_handler = logging.Handler()
    logger.addHandler(test_handler)
    assert len(logger.handlers) == initial_handler_count + 1

    # Setup logger again
    logger = LogUtils.setup_logger("test_logger")

    # Verify handlers are reset
    assert len(logger.handlers) == initial_handler_count
    assert test_handler not in logger.handlers


def test_setup_logger_with_error():
    """Test logger setup with error handling."""
    with patch("logging.getLogger") as mock_get_logger:
        mock_get_logger.side_effect = Exception("Test error")
        with pytest.raises(Exception, match="Test error"):
            LogUtils.setup_logger("test_logger")
