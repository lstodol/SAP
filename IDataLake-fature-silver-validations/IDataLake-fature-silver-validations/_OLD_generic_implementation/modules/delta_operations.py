"""Module for delta and full load logic."""

import logging
import re
import uuid
from typing import List

from delta.tables import DeltaTable
from pyspark.dbutils import DBUtils
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql.functions import col, lit, size, rank, current_timestamp, explode_outer
from pyspark.sql.types import StructType, ArrayType

from hana_connector.connection_manager import HanaETLManager, ETLPipelineManager
from hana_connector.hana_metadata_table_manager import DeltaLogManager
from modules.metadata_manager import MetadataManager
from db_methods import get_max_version_table


class DeltaOperations:
    """Contains methods for full and increment Delta Lake operations."""

    def __init__(self, spark: SparkSession, logger: logging.Logger, table_config: dict):
        """Initialize DeltaOperations.

        :param spark: SparkSession
        :param logger: logger
        :param table_config: dict
        """
        self.spark = spark
        self.logger = logger
        self.table_config = table_config
        self.target_table_name = (
            f"{table_config['target_schema']}.T_"
            f"{table_config['environment_prefix']}_"
            f"{table_config['target_table_prefix']}_"
            f"{table_config['table_name']}"
        )
        self.target_primary_keys = table_config["primary_key_columns"].split(", ")
        self.df = None
        self.delta_column_name = "delta_operation"
        self.write_option = "overwrite"
        self.external_targets = self.table_config.get("external_targets", {})
        self.metadata_handler = MetadataManager(
            spark,
            logger,
            load_type=self.table_config["load_type"],
            target_system=self.table_config["target_table_prefix"],
            target_table_name=self.target_table_name,
            schema_path="./config/metadata_schema.json",
        )
        self.job_run_id = str(uuid.uuid4())  # temporary

    

    def full_load(self):
        """Execute a full load, overwriting data in the target table."""
        query = self._read_source_query(self.table_config["source_script_path"])
        self.df = self.spark.sql(query)
        self.write_option = "overwrite"
        self.logger.info(f"[{self.target_table_name}]: Full load - dataframe completed")

    def incremental_load(self):
        """Execute an incremental load with upsert functionality."""
        query = self._read_source_query(self.table_config["source_script_path"])
        self.df = self.spark.sql(query)
        self.write_option = "merge"

        # self._upsert_data(df) #temporary disabled
        self.logger.info(f"[{self.target_table_name}]: Incremental load - dataframe completed")

    def generic_load(self):
        """Execute a generic load, incremental load with upsert functionality."""
        load_type = self.table_config["load_type"]
        is_delta_load = load_type == "incremental"
        source_table_operations = self.table_config["generic_params"]
        source_owner = source_table_operations["source_schema"]
        union_df = None
        try:
            # loop for insert update and delete
            for operation in (
                ins_upd_del
                for ins_upd_del in source_table_operations
                if ins_upd_del in ("insert", "update", "delete")
            ):

                # concatenate source_table
                source_table_wo_version = self.generic_table_name_concatenator(
                    source_table_operations[operation]
                )

                # set latest table version
                max_source_table = get_max_version_table(
                    source_owner, source_table_wo_version
                )

                # metadata insert
                self.metadata_handler.insert_metadata(
                    job_run_id=self.job_run_id,
                    source_table_name=source_table_wo_version,
                    operation=operation,
                    operation_pattern=source_table_operations[operation],
                    version=max_source_table.split("_")[-1],
                )

                # get highwater mark value from metadata table
                highwater_mark = self.metadata_handler.get_highwater_mark(source_table_wo_version)

                # incremental or full load
                if not is_delta_load or highwater_mark == "0":
                    self.df = self._load_table(max_source_table)
                else:
                    self.df = self._load_table_incremental(max_source_table, highwater_mark)

                # set new highwater mark from current dataset or maintain the old one
                new_highwater_mark = (
                    self.df.agg({self.table_config["incremental_column"]: "max"}).collect()[0][0]
                    if is_delta_load
                    else "0"
                )

                if new_highwater_mark is None:
                    new_highwater_mark = highwater_mark

                # update highwater mark with new value
                self.metadata_handler.update_metadata_highwater_mark(
                    self.job_run_id, source_table_wo_version, new_highwater_mark
                )

                # adding prefix to top hierarchy in the df
                self._add_column_prefix("event_")

                # flatten the structs and arrays to single columns
                self._flatten_dataframe(max_source_table, operation)

                # union all dataframes for generic load
                if union_df is None:
                    union_df = self.df
                else:
                    union_df = union_df.unionByName(self.df, allowMissingColumns=True)

            # set proper write option
            self.write_option = "delete_insert" if is_delta_load else "overwrite"

            # set final df
            self.df = union_df

            # select latest entries per defined business keys
            if (
                self.table_config["primary_key_columns"] is not None
                and self.table_config["primary_key_columns"] != ""
            ):
                self._select_latest_entries()

        except Exception as e:
            self.logger.error(
                f"[{self.target_table_name}]: Error in generic_load ({load_type}): {e}"
            )
            self.metadata_handler.update_metadata_status(self.job_run_id, job_status="FAILED")
            raise

        self.logger.info(
            f"[{self.target_table_name}]: Generic {load_type} load - " f"dataframe completed"
        )

    def write_to_unity_catalog(self):
        """Write the DataFrame to a Unity Catalog table, overwriting schema and data."""
        self.logger.info(f"[{self.target_table_name}]: Writing data to Unity Catalog")
        try:
            if self.write_option == "overwrite":
                self.df.write.format("delta").option("overwriteSchema", "true").mode(
                    "overwrite"
                ).saveAsTable(self.target_table_name)
            elif self.write_option == "delete_insert":
                self._delete_existing_data()

                self.df.write.format("delta").mode("append").saveAsTable(self.target_table_name)

            self.metadata_handler.update_metadata_status(self.job_run_id)
            self.metadata_handler.update_metadata_end_ts(self.job_run_id)
            self.logger.info(
                f"[{self.target_table_name}]: Data succesfully written, "
                f"with option: {self.write_option}"
            )
        except Exception as e:
            self.logger.error(
                f"[{self.target_table_name}]: Error writing to Unity Catalog "
                f"in write_to_unity_catalog: {e}"
            )
            self.metadata_handler.update_metadata_status(self.job_run_id, job_status="FAILED")
            raise

    def generic_table_name_concatenator(self, operation):
        """Concatenate table name for generic operations."""
        try:
            source_table_operations = self.table_config["generic_params"]
            source_table_pattern = source_table_operations["source_table_pattern"]
            static_prefix = source_table_operations["static_prefix"]
            environment_prefix = self.table_config["environment_prefix"]

            return f"{static_prefix}_{environment_prefix}_" f"{source_table_pattern}_{operation}"
        except Exception as e:
            self.logger.error(
                f"[{self.target_table_name}]: Error in " f"generic_table_name_concatenator: {e}"
            )

    def _read_source_query(self, script_path: str) -> str:
        """Read source query from the given script path."""
        self.logger.info(f"[{self.target_table_name}]: Reading source query")
        with open(script_path, "r") as file:
            return file.read()

    def _load_table(self, table_name: str) -> DataFrame:
        """
        Load a table from Unity Catalog by name.

        :param table_name: Name of the table to load.
        :return: Loaded DataFrame.
        """
        self.logger.info(
            f"[{self.target_table_name}]: Loading full table {table_name} to dataframe"
        )
        return self.spark.table(table_name)

    def _load_table_incremental(self, table_name: str, highwater_mark: str) -> DataFrame:
        """
        Load a table from Unity Catalog by name.

        :param table_name: Name of the table to load.
        :param highwater_mark: Starting point for incremental load.
        :return: Loaded DataFrame.
        """
        self.logger.info(
            f"[{self.target_table_name}]: Loading incremental table {table_name} "
            f"to dataframe starting from {highwater_mark}"
        )
        return self.spark.table(table_name).where(
            f"{self.table_config['incremental_column']} > '{highwater_mark}'"
        )

    def _add_column_prefix(self, prefix: str, exclude_columns: List[str] = None, exclude_column_patterns: List[str] = None):
        """
        Add a prefix to all column names except for specified columns.

        :param prefix: Prefix to add to column names.
        :param exclude_columns: Columns to exclude from prefixing (default: ['data']).
        :param exclude_column_patterns: Column pattern to exclude from prefixing (default: ['data_']).
        :return: DataFrame with prefixed column names.
        """
        try:
            if exclude_columns is None:
                exclude_columns = ["data"]

            if exclude_column_patterns is None:
                exclude_column_patterns = ["data_"]

            self.logger.info(f"[{self.target_table_name}]: Adding prefixes to dataframe")
            new_columns = {
                # Excluding columns from exclude lists: exclude_columns, exclude_column_patterns
                col_name: (f"{prefix}{col_name}" if col_name not in exclude_columns and not any(col_name.startswith(pattern) for pattern in exclude_column_patterns) else col_name)
                for col_name in self.df.columns
            }
            self.df = self.df.select([col(c).alias(new_columns[c]) for c in self.df.columns])
        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error on _add_column_prefix: {e}")
            raise

    def _select_latest_entries(self, prefix: str = "event"):
        """
        Select only the most recent row per primary keys.

        :param prefix: Prefix for column names.
        :return: DataFrame with latest entries.
        """
        try:
            self.logger.info(f"[{self.target_table_name}]: Rank and filter dataframe")
            order_by_column = f"{prefix}_{self.table_config['incremental_column']}"

            new_rank_column = "generic_RANK"
            window_details = Window.partitionBy(*self.target_primary_keys).orderBy(
                col(order_by_column).desc()
            )

            self.df = self.df.withColumn(new_rank_column, rank().over(window_details)).filter(
                col(new_rank_column) == 1
            )

            self.df = self.df.drop(new_rank_column)
        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error on _select_latest_entries: {e}")
            raise

    def _flatten_struct_column(self, struct_column: str):
        """
        Flatten a struct column, expanding its fields into individual columns.

        :param struct_column: Name of the struct column to flatten.
        :return: Flattened DataFrame.
        """
        try:
            parent = f"{struct_column}_" if struct_column != "data" else ""
            for field in self.df.select(f"{struct_column}.*").columns:
                self.df = self.df.withColumn(f"{parent}{field}", col(f"{struct_column}.{field}"))
            self.df = self.df.drop(struct_column)
        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error on _flatten_struct_column: {e}")
            raise

    def _extract_objects(self):
        """
        Recursively flatten nested STRUCTs and ARRAY<STRUCT>s.

        :return: Flattened DataFrame.
        """
        try:
            isNestedStruct, isArray = False, False

            for field in self.df.schema.fields:
                field_name = field.name
                data_type = field.dataType
                if isinstance(data_type, StructType):
                    isNestedStruct = True
                    self._flatten_struct_column(field_name)
                elif isinstance(data_type, ArrayType):
                    if self.df.filter(size(col(field_name)) > 0).count() == 0:
                        self.df = self.df.drop(field_name)
                    else:
                        isArray = True
                        self.df = self.df.withColumn(field_name, explode_outer(col(field_name)))

            if isNestedStruct or isArray:
                self._extract_objects()
        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error on _extract_objects: {e}")
            raise

    def _flatten_dataframe(self, table_name: str, operation: str):
        """Fully flatten a DataFrame.

        :param operation: Operation type.
        :return: Fully flattened DataFrame.
        """
        try:
            self.logger.info(f"[{self.target_table_name}]: Flattening dataframe")
            self._extract_objects()
            self.df = self.df.withColumn(self.delta_column_name, lit(operation))
        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error on _flatten_dataframe: {e}")
            raise

    def _drop_empty_arrays(self):
        """
        Drop columns containing only empty arrays.

        :return: DataFrame without empty array columns.
        """
        try:
            array_fields = [
                field.name
                for field in self.df.schema.fields
                if isinstance(field.dataType, ArrayType)
            ]
            for array_field in array_fields:
                if self.df.filter(size(col(array_field)) > 0).count() == 0:
                    self.df = self.df.drop(array_field)

        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error on _drop_empty_arrays: {e}")
            raise

    def _upsert_data(self):
        """Perform upsert operation using Delta Lake merge."""
        try:
            self.logger.info(f"[{self.target_table_name}]: Upserting dataframe to target table")
            merge_condition = " AND ".join(
                [f"target.{pk} = source.{pk}" for pk in self.target_primary_keys]
            )

            if not self.spark.catalog.tableExists(self.target_table_name):
                empty_df = self.df.limit(0)
                empty_df.write.format("delta").option("overwriteSchema", "true").mode(
                    "overwrite"
                ).saveAsTable(self.target_table_name)
            target_delta_table = DeltaTable.forName(self.spark, f"{self.target_table_name}")

            # self.spark.sql(f"""
            #     MERGE INTO {self.target_table_name} AS target
            #     USING ({self.df}) AS source
            #     ON {merge_condition}
            #     WHEN MATCHED THEN UPDATE SET *
            #     WHEN NOT MATCHED THEN INSERT *
            # """)
            target_delta_table.alias("target").merge(
                self.df.alias("source"), merge_condition
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error on _upsert_data: {e}")
            raise

        self.logger.info(f"[{self.target_table_name}]: Upsert completed")

    def _delete_existing_data(self):
        """Perform delete operation using Delta Lake merge."""
        try:
            self.logger.info(f"[{self.target_table_name}]: Deleting dataframe from target table")
            merge_condition = " AND ".join(
                [f"target.{pk} = source.{pk}" for pk in self.target_primary_keys]
            )

            if not self.spark.catalog.tableExists(self.target_table_name):
                empty_df = self.df.limit(0)
                empty_df.write.format("delta").option("overwriteSchema", "true").mode(
                    "overwrite"
                ).saveAsTable(self.target_table_name)

            target_delta_table = DeltaTable.forName(self.spark, f"{self.target_table_name}")

            # self.spark.sql(f"""
            #     MERGE INTO {self.target_table_name} AS target
            #     USING ({self.df}) AS source
            #     ON {merge_condition}
            #     WHEN MATCHED THEN DELETE
            # """)
            target_delta_table.alias("target").merge(
                self.df.alias("source"), merge_condition
            ).whenMatchedDelete().execute()

            self.df = self.df.filter(col(self.delta_column_name) != "delete")

        except Exception as e:
            self.logger.error(f"[{self.target_table_name}]: Error on _delete_existing_data: {e}")
            raise

        self.logger.info(f"[{self.target_table_name}]: Delete completed")

    def write_table_to_hana(self):
        """Send data to HANA when solution_config is Ture and table_config is True."""
        is_target_hana_configured = self.external_targets.get("HANA_DSP") is True
        is_sending_table_enabled = self.table_config["send_external"] is True
        # both conditions should be true to enable sending data to hana
        move_to_hana = is_target_hana_configured and is_sending_table_enabled

        self.logger.info(f"[{self.target_table_name}]: Flag for sending to HANA is: {move_to_hana}")

        if move_to_hana:
            dbutils = DBUtils(self.spark)
            scope_name = "hana_technical_user"

            etlmanager = HanaETLManager(
                spark=self.spark,
                env=self.table_config["environment_prefix"],
                host=dbutils.secrets.get(scope=scope_name, key="hana_host"),
                port=dbutils.secrets.get(scope=scope_name, key="hana_port"),
                user=dbutils.secrets.get(scope=scope_name, key="hana_username"),
                password=dbutils.secrets.get(scope=scope_name, key="hana_password"),
                databricks_schema_name=self.target_table_name.split(".")[0],
                databricks_table_name=self.target_table_name.split(".")[1],
            )

            hana_tbl_delta_log_manager = DeltaLogManager()

            df_with_timestamp = self.df.withColumn("hana_ingestion_timestamp", current_timestamp())

            etl_pipeline_manager = ETLPipelineManager(
                etlmanager,
                hana_tbl_delta_log_manager,
                df_with_timestamp,
                primary_keys=self.table_config["primary_key_columns"],
            )

            load_type = self.table_config["load_type"]

            etl_pipeline_manager.load_data(load_type=load_type)
            self.logger.info(f"[{self.target_table_name}]: The table has been sent to HANA")
