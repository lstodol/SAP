"""Logic for running tables in parallel."""

from concurrent.futures import ThreadPoolExecutor, as_completed

from modules.delta_operations import DeltaOperations
from modules.spark_utils import SparkUtils


class JobExecutor:
    """Handles execution of table load jobs with multithreading."""

    @staticmethod
    def _load_table(spark, logger, table_config):
        """
        Execute table load for a single table configuration.

        Parameters:
        - spark (SparkSession): The active Spark session.
        - logger (Logger): Logger for logging messages.
        - table_config (dict): Configuration settings for the target table.

        Raises:
        - Exception: If any error occurs during the load process.
        """
        try:
            logger.info(
                f"[{table_config['table_name']}]: "
                f"Starting load, type: {table_config['load_type']}"
            )

            SparkUtils.set_access_scope(
                spark,
                logger,
                table_name=table_config["table_name"],
                az_storage=table_config["azure_storage"],
                sc_scope=table_config["service_credential_scope"],
                sc_secret=table_config["service_credential_secret"],
                sc_id=table_config["service_credential_id"],
            )

            table_handler = DeltaOperations(spark, logger, table_config)

            # Determine load type and execute corresponding Delta operation
            if table_config["table_type"] == "generic":
                table_handler.generic_load()
            else:
                if table_config["load_type"] == "full":
                    table_handler.full_load()
                else:
                    table_handler.incremental_load()

            table_handler.write_to_unity_catalog()

            table_handler.write_table_to_hana()

            logger.info(f"[{table_config['table_name']}]: " f"Load completed succesfully")

        except Exception as e:
            logger.error(
                f"Error in_load_table during load for table "
                f"{table_config['table_name']}: {str(e)}"
            )
            raise e

    @staticmethod
    def run_table_load_in_parallel(spark, logger, active_solution_table_config: list):
        """
        Execute table loads in parallel using ThreadPoolExecutor.

        :param spark: SparkSession object.
        :param logger: Logger instance.
        :param active_solution_table_config: List of active solution table
            configs.
        """
        try:
            max_workers = len(active_solution_table_config)
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = [
                    executor.submit(
                        JobExecutor._load_table,
                        spark,
                        logger,
                        table_config,
                    )
                    for table_config in active_solution_table_config
                ]

                # Wait for all tasks to complete
                for future in as_completed(futures):
                    try:
                        future.result()
                    except Exception as e:
                        logger.error(f"Error in table load execution: {str(e)}")
                        raise

        except Exception as e:
            logger.error(f"Error in run_table_load_in_parallel: {str(e)}")
            raise
