"""Utility class for managing metadata table."""

import logging

from databricks.sdk.runtime import dbutils

from hana_connector.low_level_connectors import HanaSqlExecutor


class DeltaLogManager:
    """Manage metadata table for delta updates."""

    def __init__(self):
        """Initialize DeltaLogManager with a SQL executor."""
        scope_name = "hana_technical_user"

        self.sql_executor = HanaSqlExecutor(
            host=dbutils.secrets.get(scope=scope_name, key="hana_host"),
            port=dbutils.secrets.get(scope=scope_name, key="hana_port"),
            user=dbutils.secrets.get(scope=scope_name, key="hana_username"),
            password=dbutils.secrets.get(scope=scope_name, key="hana_password"),
        )

        # Configure logging
        self.logger = logging.getLogger(__name__)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )

    def get_current_version(self, table_name: str) -> int:
        """Retrieve the current active version of the table."""
        query = f"""
        SELECT VERSION_NUMBER
        FROM "E2E#CONSUMPTION_USER"."DELTA_LOG_MANAGEMENT"
        WHERE TABLE_NAME = '{table_name.upper()}' AND IS_ACTIVE = TRUE;
        """
        try:
            with self.sql_executor as e:
                result = e.execute(query)
            self.logger.info(
                f"Fetched current version for table {table_name}: {result}"
            )
            return result[0][0] if result else 0  # Return 0 if no records exist
        except Exception as e:
            self.logger.error(
                f"Error fetching current version for table {table_name}: {e}"
            )
            raise

    def set_new_version(self, table_name: str, new_version: int):
        """Create a new version, deactivating the old one."""
        try:
            # Deactivate the old record
            deactivate_query = f"""
            UPDATE "E2E#CONSUMPTION_USER"."DELTA_LOG_MANAGEMENT"
            SET VALID_TO = CURRENT_TIMESTAMP, IS_ACTIVE = FALSE
            WHERE TABLE_NAME = '{table_name.upper()}' AND IS_ACTIVE = TRUE;
            """
            with self.sql_executor as e:
                e.execute(deactivate_query)
            self.logger.info(f"Deactivated old version for table {table_name}")

            # Insert the new version
            insert_query = f"""
            INSERT INTO "E2E#CONSUMPTION_USER"."DELTA_LOG_MANAGEMENT"
            (TABLE_NAME, VALID_FROM, VALID_TO, VERSION_NUMBER, IS_ACTIVE)
            VALUES (
                '{table_name.upper()}',
                CURRENT_TIMESTAMP,
                '9999-12-31 23:59:59',
                {new_version},
                TRUE
            );
            """
            with self.sql_executor as e:
                e.execute(insert_query)
            self.logger.info(
                f"Inserted new version {new_version} for table {table_name}"
            )

            return new_version
        except Exception as ex:
            self.logger.error(
                f"Error setting new version {new_version} "
                f"for table {table_name}: {ex}"
            )
            raise
