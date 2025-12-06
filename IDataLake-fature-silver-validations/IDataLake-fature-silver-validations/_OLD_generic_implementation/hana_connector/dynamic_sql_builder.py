"""Module for building sql on the fly."""

import logging

from pyspark.sql.types import (
    IntegerType,
    StringType,
    FloatType,
    TimestampType,
    DateType,
    DoubleType,
    LongType,
    BooleanType,
    DecimalType,
)


class HanaSqlBuilder:
    """
    A utility class for generating SQL scripts for SAP HANA based on Spark.

    Supports staging table creation with Change Data Feed (CDF) columns.
    """

    def __init__(
        self, spark, env: str, databricks_schema_name: str, databricks_table_name: str
    ):
        """
        Initialize the HanaSqlBuilder. Used for building sql code dynamically.

        :param spark: Spark session
        :param env: environment (e.g., dev, prod)
        :param databricks_schema_name: Schema of the table.
        :param databricks_table_name: Name of the source table used to load schema.
        """
        self.spark = spark
        self.env = env

        # below are 4 parameters to tune the table naming conversion btw dbx and hana

        # databricks table name
        self.databricks_schema_name = databricks_schema_name
        self.databricks_table_name = databricks_table_name

        # HANA Schema & Table Naming
        self.hana_schema_name = "E2E#CONSUMPTION_USER"
        self.hana_table_name = self.databricks_table_name.replace(f"_{self.env}", "")

        self.staging_table_postfix = "STG"

        # Logging
        self.logger = logging.getLogger(__name__)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )
        self.df = self._build_df()  # Load schema from source table

    def _build_df(self):
        """
        Load a DataFrame from the source table name.

        :return: Spark DataFrame.
        """
        try:
            self.logger.info(
                f"Loading DataFrame from "
                f"{self.databricks_schema_name}.{self.databricks_table_name}..."
            )
            df = self.spark.table(
                f"{self.databricks_schema_name}.{self.databricks_table_name}"
            )
            self.logger.info("DataFrame loaded successfully.")
            return df
        except Exception as e:
            self.logger.error(f"Error loading DataFrame: {e}")
            raise ValueError(f"Failed to load DataFrame: {e}")

    @staticmethod
    def _map_spark_to_hana_type(spark_type):
        """Map Spark data types to HANA SQL data types."""
        if isinstance(spark_type, IntegerType):
            return "INTEGER"
        elif isinstance(spark_type, StringType):
            return "NVARCHAR(5000)"
        elif isinstance(spark_type, FloatType):
            return "REAL"
        elif isinstance(spark_type, DoubleType):
            return "DOUBLE"
        elif isinstance(spark_type, LongType):
            return "BIGINT"
        elif isinstance(spark_type, BooleanType):
            return "BOOLEAN"
        elif isinstance(spark_type, DecimalType):
            return "DECIMAL(38,10)"  # Default precision and scale
        elif isinstance(spark_type, TimestampType):
            return "TIMESTAMP"
        elif isinstance(spark_type, DateType):
            return "DATE"
        else:
            return "NVARCHAR(5000)"  # Default type for unknown types

    def build_create_table_sql(self) -> str:
        """Generate the CREATE COLUMN TABLE SQL script."""
        columns = [
            f"{field.name.upper()} {self._map_spark_to_hana_type(field.dataType)}"
            for field in self.df.schema.fields
        ]
        if not columns:
            raise ValueError("Cannot create table: DataFrame schema is empty")

        create_table_sql = f"""
        CREATE COLUMN TABLE {self.hana_schema_name}.{self.hana_table_name} (
            {', '.join(columns)},
            hana_ingestion_timestamp TIMESTAMP
        );"""
        self.logger.info(f"Generated CREATE TABLE SQL: {create_table_sql}")
        return create_table_sql

    def build_create_staging_table_sql(self) -> str:
        """Generate the CREATE COLUMN TABLE SQL script."""
        columns = [
            f"{field.name.upper()} {self._map_spark_to_hana_type(field.dataType)}"
            for field in self.df.schema.fields
        ]
        cdf_columns = [
            # CDF change type (insert/update_preimage/update_postimage/delete)
            "_CHANGE_TYPE NVARCHAR(50)",
            # Commit version
            "_COMMIT_VERSION BIGINT",
            # Commit timestamp
            "_COMMIT_TIMESTAMP TIMESTAMP",
        ]
        staging_table_sql = f"""
        CREATE COLUMN TABLE
        {self.hana_schema_name}.{self.hana_table_name}_{self.staging_table_postfix} (
            {', '.join(columns + cdf_columns)},
            hana_ingestion_timestamp TIMESTAMP
        );"""
        self.logger.info(f"Generated STAGING TABLE SQL: {staging_table_sql}")
        return staging_table_sql

    def build_merge_sql(self, primary_keys: list) -> dict:
        """Generate SQL for upsert."""
        # Generate dynamic PARTITION BY condition
        partition_by = ", ".join(primary_keys)

        # Columns for insertion
        columns = [field.name.upper() for field in self.df.schema.fields] + [
            "HANA_INGESTION_TIMESTAMP"
        ]
        columns_str = ", ".join(columns)

        staging_table = (
            f"{self.hana_schema_name}."
            f"{self.hana_table_name}_{self.staging_table_postfix}"
        )
        target_table = f"{self.hana_schema_name}.{self.hana_table_name}"

        # INSERT with deduplication by ROW_NUMBER
        insert_sql = f"""
        INSERT INTO {target_table} ({columns_str})
        SELECT DISTINCT {columns_str}
        FROM (
            SELECT
                {columns_str},
                ROW_NUMBER() OVER (
                    PARTITION BY {partition_by}
                    ORDER BY HANA_INGESTION_TIMESTAMP DESC
                ) AS rn
            FROM {staging_table} AS s
            WHERE _CHANGE_TYPE = 'insert'
             AND NOT EXISTS (
                SELECT 1 
                FROM {target_table} AS t
                WHERE {' AND '.join([f't.{pk} = s.{pk}' for pk in primary_keys])}
            )
        )
        WHERE rn = 1;
        """

        # DELETE and UPDATE
        delete_sql = f"""
        DELETE FROM {target_table} AS o
        WHERE ({partition_by}) IN (
            SELECT {partition_by}
            FROM {staging_table} AS i
            WHERE i._CHANGE_TYPE = 'delete'
        );
        """

        update_on_condition = " AND ".join([f"t.{pk} = s.{pk}" for pk in primary_keys])
        update_assignments = ",\n    ".join([f"t.{col} = s.{col}" for col in columns])

        update_sql = f"""
        MERGE INTO {target_table} AS t
        USING (
            SELECT *
            FROM {staging_table}
            WHERE _CHANGE_TYPE = 'update_postimage'
        ) AS s
        ON {update_on_condition}
        WHEN MATCHED THEN
        UPDATE SET
            {update_assignments};
        """

        return {
            "delete": delete_sql,
            "insert": insert_sql,
            "update": update_sql,
        }
