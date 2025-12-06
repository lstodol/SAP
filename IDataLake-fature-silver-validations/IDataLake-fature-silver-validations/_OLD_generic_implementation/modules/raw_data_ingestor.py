import os
import logging
from pyspark.sql import SparkSession

from modules.metadata_manager import MetadataManager

class RawDataIngestor:
    def __init__(self, spark: SparkSession, logger: logging.Logger, table_config: dict):
        """Initialize DeltaOperations.

        :param spark: SparkSession
        :param logger: logger
        :param table_config: dict
        """
        self.spark = spark
        self.logger = logger
        self.table_config = table_config

        ingestion_params = table_config['ingestion_params']

        # currently static for CDI
        self.source_table_name = (
            f"{ingestion_params['source_schema']}."
            f"{table_config['environment_prefix']}_"
            f"{table_config['target_table_prefix']}_"
            f"{ingestion_params['source_table_pattern']}"
        )

        self.target_primary_keys = table_config["primary_key_columns"].split(", ")
        self.df = None
        self.write_option = "overwrite"
        self.external_targets = self.table_config.get("external_targets", {})
        self.metadata_handler = MetadataManager(
            spark,
            logger,
            load_type=self.table_config["load_type"],
            target_system=self.table_config["target_table_prefix"],
            target_table_name=self.source_table_name,
            schema_path="./config/metadata_schema.json",
        )

    def ingest_raw_data(self, table_config):
        try:
            source_query_path = table_config["source_script_path"]
            raw_data_path = table_config["raw_data_path"]
            table_name = table_config["table_name"]

            if not os.path.isfile(source_query_path):
                raise FileNotFoundError(f"Source SQL not found at {source_query_path}")

            with open(source_query_path, "r") as f:
                query = f.read()

            df = self.spark.sql(query)
            self.logger.info(f"[{table_name}]: Ingesting raw data to {raw_data_path}")
            df.write.format("delta").mode("overwrite").save(raw_data_path)

        except Exception as e:
            self.logger.error(f"[{table_config.get('table_name', 'UNKNOWN')}]: Failed to ingest raw data: {str(e)}")
            raise