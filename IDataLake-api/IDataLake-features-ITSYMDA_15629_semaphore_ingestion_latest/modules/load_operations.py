from typing import Any
from pyspark.sql import SparkSession, DataFrame
from modules.bronze_load_manager import make_foreach_batch_writer, log_and_write_batch
from modules.log_utils import LogUtils
from modules.table_operations import TableOperations
from modules.path_utils import generate_stream_paths
from config.config_loader import Config
from databricks.sdk.runtime import dbutils
from modules.secrets_manager import set_spark_conf_for_adls, set_spark_conf_for_s3
from collections import namedtuple
from logging import Logger
import pyspark.sql.functions as F
from modules.datasources.semaphore_api import SemaphoreDataApiClient


# ====================================================================================
# HELPER METHODS: Stream reading, auth, metadata enrichment, config unpacking
# ====================================================================================

def read_autoloader_stream(spark, path, paths, options: dict):
    return (
        spark.readStream.format("cloudFiles")
        .options(
            **{
                "cloudFiles.schemaLocation": paths["schema_location"],
                "cloudFiles.includeExistingFiles": "true",
                "cloudFiles.allowOverwrites": "false",
                "cloudFiles.useIncrementalListing": "auto",
                **options
            }
        )
        .load(path)
    )


def log_execution_result(query, logger, run_id, source_name, table_name):
    try:
        query.awaitTermination()
        LogUtils.log_success(logger, run_id, source_name, table_name, "Stream completed successfully.")
    except Exception as e:
        LogUtils.log_failure(logger, run_id, source_name, table_name, "Stream failed", e)
        raise


def authorize_external_system(spark, source_cfg):
    """Authorize connection to external systems like ADLS or S3."""
    if source_cfg["interface"] == "s3":
        set_spark_conf_for_s3(
            spark,
            dbutils,
            source_cfg["dbx_secret_scope"],
            source_cfg["s3_access_key_secret"],
            source_cfg["s3_secret_key_secret"],
            source_cfg["s3_region_secret"]
        )


def add_metadata_columns(df, source_name: str):
    """Adds standard metadata columns to a streaming DataFrame."""
    return (
        df.withColumn("source", F.lit(source_name))
          .withColumn("ingest_ts", F.current_timestamp())
          .withColumn("source_file", F.input_file_name())
    )


def flatten_bronze_if_needed(spark, logger, table_cfg, bronze_target_path):
    """Executes bronze flattening if configuration specifies a flatten target."""
    if table_cfg.get("bronze_flatten_target"):
        table_cfg["target_path"] = bronze_target_path
        tbl_ops = TableOperations(spark, logger, table_cfg)
        target = table_cfg.get("bronze_target")
        logger.info(f"Starting flattening bronze for table: {target}...")
        tbl_ops.flatten_bronze()
        logger.info(f"Completed flattening bronze for table: {target}.")


# ====================================================================================
# DATA PROCESSING FUNCTIONS: Source routing, ADLS/S3/Hive stream and batch handlers
# ====================================================================================

def _process( source_env_pairs: list[tuple[str, dict[str, Any]]], spark: SparkSession, run_id, logger):
    for source_name, source_cfg in source_env_pairs:
        interface = source_cfg.get("interface")
        load_type = source_cfg.get("load_type")
        logger.info(f"Processing source '{source_name}' with interface '{interface}' and load type '{load_type}'")

        if interface == "hive" and load_type == "delta_stream":
            process_hive_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        elif interface == "hive" and load_type == "full_batch":
            process_hive_batch_bronze(source_cfg, spark, source_name, run_id, logger)
        elif interface == "api":
            process_api_bronze(source_cfg, spark, source_name, run_id, logger)
        elif interface == "adls":
            process_adls_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        elif interface == "s3":
            process_s3_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        else:
            logger.info(f"Unknown interface '{interface}' for source '{source_name}' — skipping...")

def process_all_sources(config: Config, spark: SparkSession, run_id, logger):
    """Process all active sources in configuration."""
    return _process(config.get_active_source_env_pairs(), spark, run_id, logger)


def process_by_source_name(config: Config, spark: SparkSession, run_id, param_source_name, logger):
    """Process a specific source by name."""
    return _process(config.get_active_source_env_pairs_by_source_name(param_source_name), spark, run_id, logger)


def process_adls_streams_bronze(source_cfg: dict, spark, source_name: str, run_id, logger):
    """Process ADLS autoloader streams into bronze layer."""
    interface = source_cfg.get("interface")
    bronze_target_path = source_cfg["layers"]["bronze"]["uc_target_table_path"]
    raw_path = source_cfg["layers"]["raw"]["uc_volume_path"]
    metadata_table = source_cfg["metadata_table"]
    file_format = source_cfg.get("source_file_extension")
    tables = source_cfg.get("tables", {})

    for table_name, table_cfg in tables.items():
        bronze_target_table = table_cfg.get("bronze_target")
        if not bronze_target_table:
            LogUtils.log_failure(logger, run_id, source_name, table_name, "No bronze target table specified.")
            continue

        raw_source_path = f"{raw_path}/{table_cfg.get('source_path')}"
        target_table = f"{bronze_target_path}.{bronze_target_table}"
        paths = generate_stream_paths(raw_path, bronze_target_table)
        delimiter = table_cfg.get("delimiter")
        load_type = table_cfg.get("load_type")

        if file_format == "json":
            options = {
                "cloudFiles.format": "text",
                "multiLine": "true",
                "wholetext": "true"
            }
        elif file_format == "csv":
            options = {
                "cloudFiles.format": file_format,
                "inferColumnTypes": "false",
                "schemaEvolutionMode": "rescue",
                "header": "true",
                "delimiter": delimiter
            }
        else:
            LogUtils.log_failure(logger, run_id, source_name, bronze_target_table, f"Unsupported file format: {file_format}")
            continue

        stream_df = read_autoloader_stream(spark, raw_source_path, paths, options)
        stream_df = add_metadata_columns(stream_df, source_name)

        logger.info(f"Stream started for table '{target_table}' | source: {source_name} | run_id: {run_id}")
        stream_query = (
            stream_df.writeStream.foreachBatch(
                make_foreach_batch_writer(
                    spark=spark,
                    interface=interface,
                    job_run_id=run_id,
                    target_table=target_table,
                    metadata_table = metadata_table,
                    load_type=load_type,
                    logger=logger
                )
            )
            .trigger(availableNow=True)
            .option("checkpointLocation", paths["checkpoint_location"])
            .outputMode("append")
            .start()
        )

        log_execution_result(stream_query, logger, run_id, source_name, bronze_target_table)
        flatten_bronze_if_needed(spark, logger, table_cfg, bronze_target_path)


def process_s3_streams_bronze(source_cfg: dict, spark, source_name: str, run_id, logger):
    """Process S3 streams into bronze layer."""
    authorize_external_system(spark, source_cfg)

    interface = source_cfg["interface"]
    s3_bucket = source_cfg["s3_bucket"]
    bronze_target_path = source_cfg["layers"]["bronze"]["uc_target_table_path"]
    file_format = source_cfg["source_file_extension"]
    tables = source_cfg.get("tables", {})
    raw_path = source_cfg["layers"]["raw"]["uc_volume_path"]
    metadata_table = source_cfg["metadata_table"]

    for table_name, table_cfg in tables.items():
        bronze_target_table = table_cfg.get("bronze_target")
        if not bronze_target_table:
            LogUtils.log_failure(logger, run_id, source_name, table_name, "No bronze target table specified.")
            continue

        target_table = f"{bronze_target_path}.{bronze_target_table}"
        source_path = table_cfg.get("source_path")
        s3_landing_path = f"s3a://{s3_bucket}/{source_path}"
        delimiter = table_cfg.get("delimiter")
        quote_char = table_cfg.get("quote_char")
        escape_char = table_cfg.get("escape_char")
        multiline = table_cfg.get("multiline", False)

        paths = generate_stream_paths(raw_path, bronze_target_table)

        options = {
            "cloudFiles.format": file_format,
            "inferColumnTypes": "false",
            "schemaEvolutionMode": "rescue",
            "header": "true",
            "delimiter": delimiter,
            "quote": quote_char,
            "escape": escape_char,
            "multiline": multiline
        }

        stream_df = read_autoloader_stream(spark, s3_landing_path, paths, options)
        stream_df = add_metadata_columns(stream_df, source_name)

        logger.info(f"Stream started for table '{target_table}' | source: {source_name} | run_id: {run_id}")

        stream_query = (
            stream_df.writeStream.foreachBatch(
                make_foreach_batch_writer(
                    spark=spark,
                    interface=interface,
                    job_run_id=run_id,
                    target_table=target_table,
                    metadata_table = metadata_table,
                    logger=logger
                )
            )
            .trigger(availableNow=True)
            .option("checkpointLocation", paths["checkpoint_location"])
            .outputMode("append")
            .start()
        )

        log_execution_result(stream_query, logger, run_id, source_name, bronze_target_table)
        flatten_bronze_if_needed(spark, logger, table_cfg, bronze_target_path)


def process_hive_streams_bronze(source_cfg: dict, spark, source_name: str, run_id, logger):
    # The lated code ofr hive processing is available in the repo, tag: 20251201_legacy_hive_metastore 
    logger.info(f"Not implemented for Unity Catalog")


def process_hive_batch_bronze(source_cfg: dict, spark, source_name: str, run_id, logger):
    """Process full Hive tables into bronze as batch."""
    cfg = get_config_values_source_hive(source_cfg)

    bronze_target_path = source_cfg["layers"]["bronze"]["uc_target_table_path"]
    metadata_table = source_cfg["metadata_table"]

    for table_name, table_cfg in source_cfg["tables"].items():
        bronze_target_table = table_cfg.get("bronze_target")
        if not bronze_target_table:
            LogUtils.log_failure(logger, run_id, source_name, table_name, "Missing bronze target.")
            continue

        source_tbl_name =  table_cfg.get("source_name")
        source_table = f"{cfg.source_catalog}.{cfg.source_schema}.{source_tbl_name}"
        target_table = f"{bronze_target_path}.{bronze_target_table}"

        print(f"bronze_target_table: {bronze_target_table}")
        print(f"source_table: {source_table}")
        print(f"target_table: {target_table}")
        print(f"bronze_target_path: {bronze_target_path}")
        print(f"source_tbl_name: {source_tbl_name}")

        source_df = spark.read.table(source_table)
        if table_cfg.get("bronze_filter"):
            source_df = source_df.filter(F.expr(table_cfg["bronze_filter"]))
        source_df = add_metadata_columns(source_df, source_name)

        logger.info(f"Batch processing started for table '{target_table}' | source: {source_name} | run_id: {run_id}")

        log_and_write_batch(
            spark=spark,
            df=source_df,
            interface=cfg.interface,
            job_run_id=run_id,
            target_table=target_table,
            metadata_table = metadata_table,
            source_table=source_table,
            clustering_col=cfg.clustering_col,
            logger=logger
        )

        LogUtils.log_success(logger, run_id, source_name, bronze_target_table, "Batch processing completed.")
        flatten_bronze_if_needed(spark, logger, table_cfg, bronze_target_path)


def get_config_values_source_hive(source_cfg):
    """Extract common configuration values from source config."""
    ConfigValues = namedtuple(
        "ConfigValues",
        [
            "tables",
            "source_catalog",
            "source_schema",
            "target_schema",
            "interface",
            "clustering_col"
        ],
    )
    
    env = source_cfg.get("env")
    env_mpp=source_cfg.get("env_name_mapping", {}).get(env)
    tables = source_cfg.get("tables", {})

    for t_cfg in tables.values():
        t_cfg["source_name"] = t_cfg.get("source_name").format(env_name=env_mpp) if env_mpp else t_cfg.get("source_name")
    
    return ConfigValues(
        tables=tables,
        source_catalog = source_cfg.get("source_catalog").format(env_name=env_mpp) if env_mpp else source_cfg.get("source_catalog"),
        source_schema=source_cfg.get("source_schema"),
        target_schema=source_cfg.get("target_schema"),
        interface=source_cfg.get("interface"),
        clustering_col=source_cfg.get("clustering_col")
    )

def process_api_bronze(source_cfg: dict, spark, source_name: str, run_id, logger: Logger):
    
    api_name = source_cfg.get("api_name")
    logger.info(f"Processing API {api_name}")
    if api_name ==  "semaphore_subterms":
        return process_semaphore_api_bronze(source_cfg, spark, source_name, run_id, logger)
    raise ValueError(f"Unsupported API: {api_name}!")

def process_semaphore_api_bronze(source_cfg: dict, spark: SparkSession, source_name: str, run_id, logger: Logger):

    logger.info("Reading API key secret")
    api_key = dbutils.secrets.get(scope=source_cfg["dbx_secret_scope"], key=source_cfg["api_key_secret"])

    assert api_key, "Missing Semaphore API key secret"

    api_client = SemaphoreDataApiClient(api_key, spark, logger)

    bronze_target_path = source_cfg["layers"]["bronze"]["uc_target_table_path"]
    metadata_table = source_cfg["metadata_table"]

    tables = source_cfg.get("tables", {})
    for cfg_dest_table, table_cfg in tables.items():
        bronze_target_table = table_cfg.get("bronze_target")
        load_type = table_cfg["load_type"]
        json_column = table_cfg["json_col"]
        logger.info(f"Getting semaphore data for table {cfg_dest_table}, target table: {bronze_target_table}, load_type {load_type}")

        terms : list[(str, str)] = table_cfg.get("terms", {})
        for (term_name, term_id) in terms:
            logger.info(f"Getting data for term {term_id}, term name {term_name}")
            response_json_string = api_client.get_term_data(term_id)
            
            data_df = spark.createDataFrame(
                [(term_name, term_id, response_json_string)], 
                schema=f'term_name string, term_id string, {json_column} string')

            augmented_df = add_metadata_columns(data_df, source_name)

            target_table=f"{bronze_target_path}.{bronze_target_table}"
            logger.info(f"Writing batch data {target_table}")

            log_and_write_batch(
                spark=spark,
                df=augmented_df,
                interface=source_cfg.get("interface"),
                job_run_id=run_id,
                target_table=target_table,
                source_table=term_id,
                metadata_table = metadata_table,
                load_type=load_type,
                logger=logger
            )
    
        LogUtils.log_success(logger, run_id, source_name, term_id, f"term {term_name} processing completed")
        flatten_bronze_if_needed(spark, logger, table_cfg, bronze_target_path)
