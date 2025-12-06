"""Manages metadata table for high watermark logic."""

import json
import logging
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType


class MetadataManager:
    """Class to manage the cxsc.generic_metadata table."""

    def __init__(
        self,
        spark: SparkSession,
        logger: logging.Logger,
        load_type: str,
        target_system: str,
        target_table_name: str,
        metadata_table_name: str = "cxsc.generic_metadata",
        schema_path: str = None,
    ):
        """
        Initialize the MetadataManager.

        Args:
            spark (SparkSession): The Spark session object.
            logger (logging.Logger): Logging
            table_config (dict): Configuration dictionary for the job.
            table_name (str): The metadata table name (default: cxsc.generic_metadata).
            schema_path (str): Path to the metadata schema JSON file (optional).
        """
        self.spark = spark
        self.logger = logger
        self.load_type = load_type
        self.target_system = target_system
        self.target_table_name = target_table_name
        self.metadata_table_name = metadata_table_name

        # load metadata table schema from file
        self.schema = self._load_schema(schema_path) if schema_path else None

        # metadata table as delta table
        self.metadata_table = DeltaTable.forName(spark, metadata_table_name)

        # partition condition to efficiently get the data
        self.partition_condition = (
            f"target_system = '{self.target_system}' and "
            f"target_table_name = '{self.target_table_name}'"
        )

    def _load_schema(self, schema_path: str) -> StructType:
        """
        Load the metadata table schema from a JSON file.

        Args:
            schema_path (str): Path to the JSON schema file.

        Returns:
            StructType: The schema as a Spark StructType object.
        """
        with open(schema_path, "r") as f:
            schema_json = json.load(f)

        return StructType(
            [
                StructField(field["name"], self._get_spark_type(field["type"]), True)
                for field in schema_json["fields"]
            ]
        )

    @staticmethod
    def _get_spark_type(data_type: str):
        """Map schema data types to Spark SQL types.

        Args:
            data_type (str): Data type as a string.

        Returns:
            DataType: Corresponding Spark SQL data type.
        """
        mapping = {
            "STRING": StringType(),
            "TIMESTAMP": TimestampType(),
        }
        return mapping.get(data_type.upper(), StringType())

    def insert_metadata(
        self,
        job_run_id: str,
        source_table_name: str,
        operation: str = "insert",
        operation_pattern: str = None,
        version: str = "",
    ):
        """
        Insert a new metadata record when the job starts.

        Args:
            job_run_id (str): Unique identifier for the job run.
        """
        # operation = self.table_config["table_type"] == "generic"
        try:
            self.logger.info(f"[{self.target_table_name}]: Inserting metadata")
            metadata = {
                "job_run_id": job_run_id,
                "target_system": self.target_system,
                "target_table_name": self.target_table_name,
                "source_table_name": source_table_name,
                "load_type": self.load_type,
                "highwater_mark": None,
                "job_status": "RUNNING",
                "schema_version": version,
                "operation": operation,
                "operation_pattern": operation_pattern,
                "start_ts": datetime.now(),
                "end_ts": None,
            }

            df = self.spark.createDataFrame([metadata], schema=self.schema)
            df.write.format("delta").mode("append").saveAsTable(self.metadata_table_name)
        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error insert_metadata: {str(e)}")
            raise e

    def update_metadata_status(self, job_run_id: str, job_status: str = "COMPLETED"):
        """
        Update the metadata record job status.

        Args:
            job_run_id (str): Unique identifier for the job run.
        """
        try:
            self.logger.info(f"[{self.target_table_name}]: Updating metadata")

            # Update the record for the given job_run_id
            self.metadata_table.update(
                condition=f"{self.partition_condition} and job_run_id = '{job_run_id}'",
                set={"job_status": f"'{job_status}'"},
            )

        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error update_metadata: {str(e)}")
            raise e

    def update_metadata_end_ts(self, job_run_id: str):
        """
        Update the metadata record when the job ends.

        Args:
            job_run_id (str): Unique identifier for the job run.
        """
        try:
            self.logger.info(f"[{self.target_table_name}]: Updating metadata end_ts")

            # Read the metadata table as a Delta table

            # Update the record for the given job_run_id
            self.metadata_table.update(
                condition=f"{self.partition_condition} and job_run_id = '{job_run_id}'",
                set={"end_ts": f"'{datetime.now()}'"},
            )

        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error update_metadata_end_ts: {str(e)}")
            raise e

    def update_metadata_highwater_mark(
        self, job_run_id: str, source_table_name: str, highwater_mark
    ):
        """
        Update the metadata record with highwater mark.

        Args:
            job_run_id (str): Unique identifier for the job run.
        """
        try:
            self.logger.info(f"[{self.target_table_name}]: Updating metadata highwater mark")

            # Update the record for the given job_run_id
            condition = (
                f"{self.partition_condition} and "
                f"job_run_id = '{job_run_id}' and "
                f"source_table_name = '{source_table_name}'"
            )
            self.metadata_table.update(
                condition=condition,
                set={"highwater_mark": f"'{highwater_mark}'"},
            )

        except Exception as e:
            self.logger.error(
                f"[{self.target_table_name}]: Error update_metadata_highwater_mark: " f"{str(e)}"
            )
            raise e

    def get_highwater_mark(self, source_table_name: str) -> str:
        """Get latest highwater mark from metadata table."""
        try:
            get_highwater_mark_query = f"""
            SELECT highwater_mark as latest_highwater_mark
            FROM {self.metadata_table_name}
            WHERE source_table_name = '{source_table_name}'
            AND job_run_id = (
                SELECT job_run_id
                FROM (
                    SELECT job_run_id,
                           ROW_NUMBER() OVER (ORDER BY end_ts DESC NULLS LAST) as RN
                    FROM {self.metadata_table_name}
                    WHERE source_table_name = '{source_table_name}'
                    AND job_status = 'SUCCESS'
                ) ranked
                WHERE RN = 1
            )
            """

            result = self.spark.sql(get_highwater_mark_query).collect()
            # Handle empty or null results
            if result and result[0]["latest_highwater_mark"] is not None:
                hwm_value = result[0]["latest_highwater_mark"]
            else:
                hwm_value = "0"

            return hwm_value

        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error get_highwater_mark: {str(e)}")
            raise e
