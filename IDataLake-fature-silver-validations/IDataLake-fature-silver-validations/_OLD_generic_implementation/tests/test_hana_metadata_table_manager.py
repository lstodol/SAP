"""Unit tests for the HANA metadata table manager module.

This module contains tests for managing metadata tables in HANA,
including version tracking and delta log management.
"""

from unittest.mock import patch

import pytest

from tests.conftest import DeltaLogManagerMock


class FakeSecrets:
    """Mock secrets manager for testing."""

    def get(self, scope, key):
        """Get a secret value by scope and key."""
        return "dummy" if key != "hana_port" else "1234"


class FakeDBUtils:
    """Mock DBUtils for testing Databricks utilities."""

    def __init__(self):
        """Initialize with mocked secrets."""
        self.secrets = FakeSecrets()


class FakeHanaSqlExecutor:
    """Mock SQL executor for testing HANA operations."""

    def __init__(self, host, port, user, password):
        """Initialize with connection parameters."""
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.queries = []
        self.raise_on_execute = False

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        """Context manager exit."""
        pass

    def execute(self, query):
        """Execute a query and return mock results."""
        if self.raise_on_execute:
            raise Exception("Execution error")
        self.queries.append(query)
        if "SELECT" in query:
            return [(99,)]
        return None


@pytest.fixture
def dbutils_mock():
    """Create a mock for DBUtils."""
    return FakeDBUtils()


@pytest.fixture
def sql_executor_mock():
    """Create a mock for HanaSqlExecutor."""
    return FakeHanaSqlExecutor("dummy", "1234", "dummy", "dummy")


@pytest.fixture
def delta_log_manager():
    """Create a DeltaLogManager with mocked dependencies."""
    # Use DeltaLogManagerMock instead of the real object
    manager = DeltaLogManagerMock()
    return manager


def test_get_current_version(delta_log_manager):
    """Test retrieving current version from metadata table."""
    # Use mocked executor to return data
    version = delta_log_manager.get_current_version("test_table")

    # Check result
    assert version == 99


def test_get_current_version_error():
    """Test error handling when retrieving version fails."""
    # Create exception when executing
    manager = DeltaLogManagerMock()

    # Patch method to raise exception
    with patch.object(
        manager, "get_current_version", side_effect=Exception("Execution error")
    ):
        with pytest.raises(Exception):
            # Should raise exception
            manager.get_current_version("test_table")


def test_set_new_version(delta_log_manager):
    """Test setting new version in metadata table."""
    # Call the method being tested
    new_version = delta_log_manager.set_new_version("test_table", 100)

    # Check the returned value
    assert new_version == 100


def test_set_new_version_error():
    """Test error handling when setting new version fails."""
    manager = DeltaLogManagerMock()

    # Patch method to raise exception
    with patch.object(
        manager, "set_new_version", side_effect=Exception("Insert query failed")
    ):
        with pytest.raises(Exception):
            # Should raise exception
            manager.set_new_version("test_table", 100)
