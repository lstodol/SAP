import logging
from pyspark.sql import SparkSession
import re

def get_max_version_table(spark: SparkSession, logger: logging.Logger, schema_name: str, input_table: str) -> str:
    """
    Dynamically determine the table name with the maximum version suffix.

    :param schema_name: Schema name of the table.
    :param input_table: Input table name without version suffix.
    :return: Full table name with the highest version suffix.
    """
    try:
        base_table_name = input_table
        tables_df = spark.sql(f"SHOW TABLES IN {schema_name}")

        available_tables = (
            tables_df.filter(tables_df.tableName.startswith(base_table_name))
            .select("tableName")
            .rdd.flatMap(lambda x: x)
            .collect()
        )

        pattern = rf"{base_table_name}_(\d+)$"
        versions = [
            int(re.search(pattern, table).group(1))
            for table in available_tables
            if re.search(pattern, table)
        ]

        if not versions:
            error_msg = (
                f"No tables found matching pattern {base_table_name}_<version> "
                f"in schema '{schema_name}'."
            )
            logger.error(error_msg)
            raise ValueError(error_msg)

        max_version = max(versions)
        return f"{schema_name}.{base_table_name}_{max_version}"

    except ValueError as ve:
        logger.error(f"[{input_table}]: _get_max_version_table: {str(ve)}")
        raise
    except Exception as e:
        error_msg = (
            f"[{input_table}]: _get_max_version_table: "
            f"An error occurred while determining the maximum table version: {e}"
        )
        logger.error(error_msg)
        raise RuntimeError(
            f"Failed to determine maximum version for table "
            f"{input_table}: {str(e)}"
        )