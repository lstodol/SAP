"""Main logic for HANA Connector."""

import json
import logging
import re
from typing import Union

import pyspark.sql
from pyspark.sql.functions import lit, current_timestamp
from pyspark.sql.types import StringType

from hana_connector.dynamic_sql_builder import HanaSqlBuilder
from hana_connector.hana_metadata_table_manager import DeltaLogManager
from hana_connector.low_level_connectors import HanaJdbcWriter, HanaSqlExecutor


class HanaETLManager:
    """
    Manage ETL operations on HANA.

    Using:
    HanaJdbcWriter - for data transfer from dbx to HANA
    HanaSqlExecutor - for executing sql commands on HANA
    HanaSqlBuilder - for building SQL code dynamically
    """

    def __init__(
        self,
        spark,
        env: str,
        host: str,
        port: int,
        user: str,
        password: str,
        databricks_schema_name: str,
        databricks_table_name: str,
        jdbc_driver: str = "com.sap.db.jdbc.Driver",
    ):
        """Initialize HanaETLManager with settings for HANA."""
        self.spark = spark
        self.env = env

        # dbx configs
        self.databricks_schema_name = databricks_schema_name
        self.databricks_table_name = databricks_table_name

        # hana configs
        self.hana_schema_name = "E2E#CONSUMPTION_USER"
        self.hana_table_name = self.databricks_table_name.replace(f"_{self.env}", "")

        # service classes initiated
        self.jdbc_writer = HanaJdbcWriter(self.spark, host, port, user, password, jdbc_driver)
        self.sql_executor = HanaSqlExecutor(host, port, user, password)
        self.sql_builder = HanaSqlBuilder(
            self.spark,
            self.env,
            self.databricks_schema_name,
            self.databricks_table_name,
        )

        self.logger = logging.getLogger(__name__)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )

    def enable_change_data_feed_in_dbx(self):
        """Enable Change Data Feed (CDF) for a Databricks Delta table."""
        query = f"""
            ALTER TABLE {self.databricks_schema_name}.{self.databricks_table_name}
            SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
        """
        try:
            self.spark.sql(query)
            self.logger.info(
                "CDF enabled for table "
                f"{self.databricks_schema_name}.{self.databricks_table_name}"
            )
        except Exception as e:
            self.logger.error(
                f"Failed to enable CDF for table '{self.databricks_table_name}': {e}",
                exc_info=True,
            )
            raise

    def table_exists(self) -> bool:
        """
        Check if a table exists in the specified SAP HANA schema.

        returns: bool
        """
        query = f"""
            SELECT COUNT(*)
            FROM SYS.TABLES
            WHERE TABLE_NAME = '{self.hana_table_name.upper()}'
              AND SCHEMA_NAME = '{self.hana_schema_name.upper()}'
        """

        try:
            with self.sql_executor as executor:
                self.logger.info(
                    "Checking if table "
                    f"'{self.hana_table_name}' exists in "
                    f"schema '{self.hana_schema_name}'"
                )
                count = executor.execute(query)[0][0]
                return count > 0
        except Exception as e:
            self.logger.error(
                f"Failed to check if table '{self.hana_table_name}' exists: {e}",
                exc_info=True,
            )
            raise

    def truncate_table(self):
        """
        Truncate the specified table in the SAP HANA schema.

        returns: None
        """
        # Construct the SQL query to truncate the table
        query = f"""
            TRUNCATE TABLE {self.hana_schema_name}.{self.hana_table_name};
        """

        try:
            with self.sql_executor as executor:
                self.logger.info(
                    f"Truncating table '{self.hana_table_name}' in "
                    f"schema '{self.hana_schema_name}'"
                )
                # Execute the truncate command
                executor.execute(query)
        except Exception as e:
            self.logger.error(
                f"Failed to truncate table '{self.hana_table_name}': {e}", exc_info=True
            )
            raise

    def truncate_staging_table(self):
        """
        Truncate the specified table in the SAP HANA schema.

        returns: None
        """
        # Construct the SQL query to truncate the table
        query = f"""
            TRUNCATE TABLE {self.hana_schema_name}.{self.hana_table_name}_STG;
        """

        try:
            with self.sql_executor as executor:
                self.logger.info(
                    f"Truncating staging table '{self.hana_table_name}_STG' in "
                    f"schema '{self.hana_schema_name}'"
                )
                # Execute the truncate command
                executor.execute(query)
        except Exception as e:
            self.logger.error(
                f"Failed to truncate staging table '{self.hana_table_name}_STG': " f"{e}",
                exc_info=True,
            )
            raise

    def create_staging_table_in_hana(self):
        """
        DDL execution to create staging table.

        (staging table for change data feed, CDF).
        """
        create_staging_table_sql = self.sql_builder.build_create_staging_table_sql()

        try:
            with self.sql_executor as executor:
                self.logger.info(
                    f"Creating staging table '{self.hana_schema_name}_STG' in "
                    f"schema '{self.hana_schema_name}'"
                )
                # Execute the table creation SQL
                executor.execute(create_staging_table_sql)
        except Exception as e:
            self.logger.error(
                f"Failed to create target table '{self.hana_table_name}_STG': " f"{e}",
                exc_info=True,
            )
            raise

    def create_target_table_in_hana(self):
        """Create a target table in the SAP HANA instance."""
        # build the table creation code using the sql builder class
        create_table_sql = self.sql_builder.build_create_table_sql()

        try:
            with self.sql_executor as executor:
                self.logger.info(
                    f"Creating target table '{self.hana_table_name}' in "
                    f"schema '{self.hana_schema_name}'"
                )
                # Execute the table creation SQL
                executor.execute(create_table_sql)
        except Exception as e:
            self.logger.error(
                f"Failed to create target table '{self.hana_table_name}': " f"{e}",
                exc_info=True,
            )
            raise

    def insert_into_target_table_in_hana(self, df):
        """
        Insert data from a source table into the target table in SAP HANA.

        params:
            df: spark dataframe - in our case - databricks table
        """
        try:
            self.logger.info(
                f"Inserting data into target table '{self.hana_table_name}' in "
                f"schema '{self.hana_schema_name}'"
            )
            # Write the DataFrame to the target table using JDBC
            self.jdbc_writer.write_to_table(
                df=df,
                table_name=f"{self.hana_schema_name}.{self.hana_table_name}",
                mode="append",
            )
            self.logger.info(
                f"Data successfully inserted into target table " f"'{self.hana_table_name}'"
            )
        except Exception as e:
            self.logger.error(
                f"Failed to insert data into target table " f"'{self.hana_table_name}': {e}",
                exc_info=True,
            )
            raise

    def merge_into_target_table(self, primary_keys: list):
        """Merge data into the target table."""
        merge_sql_dict = self.sql_builder.build_merge_sql(primary_keys)

        try:
            with self.sql_executor as executor:
                self.logger.info(
                    f"Merging data from staging table into target table "
                    f"'{self.hana_table_name}'"
                )
                # Execute the merge SQL statements in order: delete, update, insert
                for operation in ["delete", "update", "insert"]:
                    executor.execute(merge_sql_dict[operation])
        except Exception as e:
            self.logger.error(
                f"Failed to merge data into target table '{self.hana_table_name}': {e}",
                exc_info=True,
            )
            raise

    def get_table_changes(self, start_version: int) -> pyspark.sql.DataFrame:
        """
        Get changes from the table's history starting from a specific version.

        :param start_version: Starting version number to get changes from.
        :return: DataFrame containing the changes.
        """
        try:
            self.logger.info(
                f"Getting changes for table '{self.databricks_table_name}' "
                f"from version {start_version}"
            )

            query = f"""
            select * from table_changes(
                '{self.databricks_schema_name}.{self.databricks_table_name}',
                {start_version}
            )
            """

            self.logger.debug(f"Executing query: {query}")

            df = self.spark.sql(query)

            df_with_timestamp = df.withColumn("hana_ingestion_timestamp", current_timestamp())

            self.logger.info("Successfully retrieved table changes.")

            return df_with_timestamp

        except Exception as e:
            self.logger.error(
                f"Failed to get changes for table '{self.databricks_table_name}': {e}",
                exc_info=True,
            )
            raise

    def insert_into_staging_table(self, df):
        """
        Insert data into the staging table.

        :param df: DataFrame to insert.
        """
        try:
            self.logger.info(
                f"Inserting data into staging table '{self.hana_table_name}_STG' "
                f"in schema '{self.hana_schema_name}'"
            )
            self.jdbc_writer.write_to_table(
                df=df,
                table_name=f"{self.hana_schema_name}.{self.hana_table_name}_STG",
                mode="append",
            )
        except Exception as e:
            self.logger.error(
                f"Failed to insert data into staging table  " f"'{self.hana_table_name}_STG': {e}",
                exc_info=True,
            )
            raise

    def get_latest_databricks_table_version(self) -> int:
        """
        Get the latest version number of the Databricks Delta table.

        :return: Latest version number.
        """
        try:
            self.logger.info(
                f"Fetching latest version for table: "
                f"{self.databricks_schema_name}.{self.databricks_table_name}"
            )

            query = f"""
            SELECT max(version)
            FROM (DESCRIBE HISTORY
            {self.databricks_schema_name}.{self.databricks_table_name})
            """

            self.logger.debug(f"Executing query: {query}")

            result = self.spark.sql(query).collect()

            # Extract version number from query result
            version = result[0][0] if result else None

            if version is not None:
                self.logger.info(f"Latest table version retrieved: {version}")
            else:
                self.logger.warning("No version information found for the table.")

            return version

        except Exception as e:
            self.logger.error(
                f"Failed to get latest version for table" f"'{self.databricks_table_name}': {e}",
                exc_info=True,
            )
            raise


class ETLPipelineManager:
    """High-level manager for orchestrating ETL workflows."""

    def __init__(
        self,
        etl_manager: HanaETLManager,
        metadata_controller: DeltaLogManager,
        df: pyspark.sql.DataFrame = None,
        primary_keys: Union[list | str] = None,
    ):
        """
        Initialize a class instance.

        :param etl_manager: Manages ETL operations on HANA
        :param metadata_controller: Handles metadata versioning for delta loads
        :param df: Spark DataFrame containing data to process
        :param primary_keys: Primary keys for merge operations
        """
        self.etl_manager = etl_manager
        self.metadata_controller = metadata_controller

        # Temporary solution for passing DataFrame; consider refactoring later
        self.df = ETLPipelineManager._mask_pii_columns(df)
        self.primary_keys = primary_keys

        self.logger = logging.getLogger(__name__)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )

    def load_data(self, load_type):
        """
        Determine the type of load to process (full or incremental).

        :param load_type: Type of load ('full' or 'incremental')
        """
        self.logger.info(f"Initiating {load_type} data load.")

        if load_type == "full":
            self.load_full()
        elif load_type == "incremental":
            self.load_delta()
        else:
            self.logger.error(f"Invalid load type specified: {load_type}")
            raise ValueError("Invalid load type. Use 'full' or 'incremental'")

    def load_full(self):
        """Execute a full load."""
        self.logger.info("Performing full load.")

        if self.etl_manager.table_exists():
            self.logger.info("Target table exists. Truncating and loading data.")
            self.etl_manager.truncate_table()
            self.etl_manager.insert_into_target_table_in_hana(self.df)
        else:
            self.logger.info("Target table does not exist. Creating and loading data.")
            self.etl_manager.create_target_table_in_hana()
            self.etl_manager.insert_into_target_table_in_hana(self.df)

        self.logger.info("Full load completed successfully.")

    def load_delta(self):
        """Execute delta load."""
        self.logger.info("Starting delta load process.")

        table_identifier = (
            f"{self.etl_manager.hana_schema_name}." f"{self.etl_manager.hana_table_name}"
        )
        last_processed_version = self.metadata_controller.get_current_version(table_identifier)

        if last_processed_version:
            self.logger.info(f"Last processed version: {last_processed_version}")

            df = self.etl_manager.get_table_changes(last_processed_version)
            df = ETLPipelineManager._mask_pii_columns(df)

            updated_version = self.etl_manager.get_latest_databricks_table_version()

            self.etl_manager.truncate_staging_table()
            self.etl_manager.insert_into_staging_table(df)
            self.etl_manager.merge_into_target_table(
                primary_keys=(
                    self.primary_keys
                    if isinstance(self.primary_keys, list)
                    else [self.primary_keys]
                )
            )

            self.metadata_controller.set_new_version(
                table_name=table_identifier, new_version=updated_version
            )
            self.logger.info("Delta load completed successfully.")

        else:
            self.logger.info("No previous metadata found. Performing initial setup.")
            self.etl_manager.enable_change_data_feed_in_dbx()
            self.etl_manager.create_staging_table_in_hana()

            updated_version = self.etl_manager.get_latest_databricks_table_version()

            self.etl_manager.truncate_table()
            self.etl_manager.insert_into_target_table_in_hana(df=self.df)

            self.metadata_controller.set_new_version(
                table_name=table_identifier, new_version=updated_version
            )
            self.logger.info("Initial full load (baseline) " "completed and metadata initialized.")

    @staticmethod
    def _mask_pii_columns(df):
        """
        Masks PII columns identified by patterns from the config JSON.

        :param df: Input DataFrame potentially containing PII columns
        :return: DataFrame with PII columns masked
        """
        original_columns = df.columns

        pii_patterns = ETLPipelineManager._load_pii_patterns()

        pii_columns = [
            column
            for column in original_columns
            if any(re.search(pattern, column, re.IGNORECASE) for pattern in pii_patterns)
        ]

        for column in pii_columns:
            df = df.withColumn(column, lit(None).cast(StringType()))

        return df.select(original_columns)

    @staticmethod
    def _load_pii_patterns(json_location: str = None) -> list:
        """
        Load patterns from a JSON configuration file to identify PII columns.

        :param json_location: Path to the JSON file; defaults to
            '../config/pii_columns_config.json'
        :return: List of regex patterns for identifying PII columns
        """
        if json_location:
            json_location = json_location
        else:
            json_location = "./config/pii_columns_config.json"

        with open(json_location, "r") as file:
            config_data = json.load(file)

        return config_data["column_patterns"]
