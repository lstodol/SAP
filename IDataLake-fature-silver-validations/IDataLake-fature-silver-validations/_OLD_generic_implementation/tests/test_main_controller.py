"""Unit tests for the main controller module."""

from unittest.mock import MagicMock, patch

import pytest

from modules.main_controller import main


@pytest.fixture
def mock_spark():
    """Create a mock Spark session for testing."""
    spark = MagicMock()
    return spark


@pytest.fixture
def mock_logger():
    """Create a mock logger for testing."""
    logger = MagicMock()
    return logger


def test_main_success(mock_spark, mock_logger):
    """Test successful execution of main function."""
    with patch(
        "modules.main_controller.SparkUtils.get_spark_session", return_value=mock_spark
    ), patch(
        "modules.main_controller.LogUtils.setup_logger", return_value=mock_logger
    ), patch(
        "modules.main_controller.ConfigLoader"
    ) as mock_config_loader, patch(
        "modules.main_controller.JobExecutor.run_table_load_in_parallel"
    ) as mock_job_executor:
        # Configure ConfigLoader mock
        mock_config_loader_instance = MagicMock()
        mock_config_loader.return_value = mock_config_loader_instance

        # Configure return values for ConfigLoader methods
        mock_config_loader_instance.load_solution_config.return_value = [
            {"solution_name": "test_solution", "is_active": True}
        ]
        mock_config_loader_instance.load_table_configs.return_value = [
            {"solution_name": "test_solution", "is_active": True}
        ]
        mock_config_loader_instance.load_environment_configs.return_value = [
            {"is_active": True}
        ]

        # Call main()
        main()

        # Verify that all required methods were called
        mock_logger.info.assert_any_call("Starting main controller.")
        mock_config_loader_instance.load_solution_config.assert_called_once()
        mock_config_loader_instance.load_table_configs.assert_called_once()
        mock_config_loader_instance.load_environment_configs.assert_called_once()
        mock_job_executor.assert_called_once()
        mock_logger.info.assert_any_call("Main controller completed all tasks.")


def test_main_no_active_solutions(mock_spark, mock_logger):
    """Test main function when no active solutions are found."""
    with patch(
        "modules.main_controller.SparkUtils.get_spark_session", return_value=mock_spark
    ), patch(
        "modules.main_controller.LogUtils.setup_logger", return_value=mock_logger
    ), patch(
        "modules.main_controller.ConfigLoader"
    ) as mock_config_loader:
        # Configure ConfigLoader mock
        mock_config_loader_instance = MagicMock()
        mock_config_loader.return_value = mock_config_loader_instance

        # Configure return values for ConfigLoader methods
        mock_config_loader_instance.load_solution_config.return_value = [
            {"solution_name": "test_solution", "is_active": False}
        ]

        # Call main()
        main()

        # Verify that logger was called with message about no active solutions
        mock_logger.info.assert_any_call("No active solutions found. Exiting.")


def test_main_error_handling(mock_spark, mock_logger):
    """Test error handling in main function."""
    with patch(
        "modules.main_controller.SparkUtils.get_spark_session", return_value=mock_spark
    ), patch(
        "modules.main_controller.LogUtils.setup_logger", return_value=mock_logger
    ), patch(
        "modules.main_controller.ConfigLoader"
    ) as mock_config_loader:
        # Configure ConfigLoader mock to raise an exception
        mock_config_loader_instance = MagicMock()
        mock_config_loader.return_value = mock_config_loader_instance
        mock_config_loader_instance.load_solution_config.side_effect = Exception(
            "Test error"
        )

        # Verify that exception is propagated
        with pytest.raises(Exception) as exc_info:
            main()

        assert str(exc_info.value) == "Test error"
        mock_logger.error.assert_called_once()
