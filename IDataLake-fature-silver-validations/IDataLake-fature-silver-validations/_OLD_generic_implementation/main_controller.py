"""Entry point for script execution."""

from modules.config_loader import ConfigLoader
from modules.job_executor import JobExecutor
from modules.log_utils import LogUtils
from modules.spark_utils import SparkUtils

# Initialize Spark session, logger, and configuration loader
spark = SparkUtils.get_spark_session()
logger = LogUtils.setup_logger("MainController")


def main():
    """
    Orchestrate function to execute table loads based on configurations.

    in parallel.
    """
    logger.info("Starting main controller.")

    try:
        # Initialize ConfigLoader with error handling
        config_loader = ConfigLoader(logger, "./config")

        # Load configurations and filter active solutions and tables for processing
        solution_configs = config_loader.load_solution_config()
        active_solutions = [sol for sol in solution_configs if sol["is_active"]]

        # Check if there are active solutions
        if not active_solutions:
            logger.info("No active solutions found. Exiting.")
            return

        table_configs = config_loader.load_table_configs(active_solutions)
        active_tables = [tab for tab in table_configs if tab["is_active"]]

        environment_configs = config_loader.load_environment_configs()
        active_environment = [env for env in environment_configs if env["is_active"]]

        active_solution_table_config = [
            {**sol, **table, **env}
            for sol in active_solutions
            for table in active_tables
            for env in active_environment
            if sol["solution_name"] == table["solution_name"]
        ]

        # Run table load jobs in parallel
        logger.info(
            f"Starting parallel execution for "
            f"{len(active_solution_table_config)} "
            f"tables."
        )
        JobExecutor.run_table_load_in_parallel(
            spark, logger, active_solution_table_config
        )

    except Exception as e:
        logger.error(f"An error occurred in main controller: " f"{str(e)}")
        raise e  # Optionally re-raise to halt execution

    logger.info("Main controller completed all tasks.")


if __name__ == "__main__":
    main()
