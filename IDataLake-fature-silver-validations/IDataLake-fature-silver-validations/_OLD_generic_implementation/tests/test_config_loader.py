"""Unit tests for the ConfigLoader module.

This module contains tests for configuration loading functionality,
including solution, table, and environment configurations.
"""

import json
import os
from unittest.mock import Mock

import pytest

from modules.config_loader import ConfigLoader


@pytest.fixture
def mock_logger():
    """Create a mock logger for testing."""
    logger = Mock()
    logger.info = Mock()
    logger.error = Mock()
    return logger


@pytest.fixture
def config_path(tmp_path):
    """Provide a temporary path for configuration files."""
    return str(tmp_path)


@pytest.fixture
def config_loader(mock_logger, config_path):
    """Create a ConfigLoader instance for testing."""
    return ConfigLoader(mock_logger, config_path)


@pytest.fixture
def sample_solution_config():
    """Provide sample solution configuration data."""
    return {
        "solutions": [
            {
                "solution_name": "test_solution",
                "is_active": True,
                "description": "Test solution",
            }
        ]
    }


@pytest.fixture
def setup_config_files(config_path, sample_solution_config):
    """Set up configuration files for testing."""
    # Create config files
    os.makedirs(os.path.join(config_path, "table_configs/test_solution"), exist_ok=True)

    with open(os.path.join(config_path, "solution_config.json"), "w") as f:
        json.dump(sample_solution_config, f)

    with open(
        os.path.join(config_path, "table_configs/test_solution/table_config.json"), "w"
    ) as f:
        json.dump({"table": "test_table"}, f)

    with open(os.path.join(config_path, "environment_config.json"), "w") as f:
        json.dump({"env": "test"}, f)


def test_load_solution_config_success(
    config_loader, setup_config_files, sample_solution_config
):
    """Test successful loading of solution configuration"""
    result = config_loader.load_solution_config()
    assert result == sample_solution_config


def test_load_solution_config_error(config_loader, mock_logger):
    """Test error handling when loading configuration"""
    with pytest.raises(FileNotFoundError):
        config_loader.load_solution_config()
    mock_logger.error.assert_called_once()


def test_load_table_configs_success(
    config_loader, setup_config_files, sample_solution_config
):
    """Test successful loading of table configurations"""
    result = config_loader.load_table_configs(sample_solution_config["solutions"])
    assert len(result) == 1
    assert result[0]["table"] == "test_table"


def test_load_table_configs_error(config_loader, mock_logger, sample_solution_config):
    """Test error handling when loading table configurations"""
    with pytest.raises(FileNotFoundError):
        config_loader.load_table_configs(sample_solution_config["solutions"])
    mock_logger.error.assert_called_once()


def test_load_environment_configs_success(config_loader, setup_config_files):
    """Test successful loading of environment configurations"""
    result = config_loader.load_environment_configs()
    assert result == {"env": "test"}


def test_load_environment_configs_error(config_loader, mock_logger):
    """Test error handling when loading environment configurations"""
    with pytest.raises(FileNotFoundError):
        config_loader.load_environment_configs()
    mock_logger.error.assert_called_once()
