from pyspark.sql import SparkSession, DataFrame
from modules.bronze_load_manager import make_foreach_batch_writer
from modules.log_utils import LogUtils
from modules.table_operations import TableOperations
from config.config_loader import Config
from databricks.sdk.runtime import dbutils
from modules.secrets_manager import set_spark_conf_for_adls, set_spark_conf_for_s3
from pyspark.sql.types import StringType
import pyspark.sql.functions as F
from collections import namedtuple

def process_all_sources(config: Config, spark: SparkSession, run_id, logger):
    """Helper function to process all active sources in a loop providing configuration class"""
    for source_name, source_cfg in config.get_active_source_env_pairs():

        interface = source_cfg.get("interface")
        if interface == "hive":
            process_hive_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        elif interface == "api":
            """To be defined later"""
            pass
        elif interface == "adls":
            process_adls_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        elif interface == "s3":
            process_s3_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        else:
            logger.info(f"Unknown interface '{interface}' for source '{source_name}' — skipping...")


def process_by_source_name(config: Config, spark: SparkSession, run_id, param_source_name, logger):
    for source_name, source_cfg in config.get_active_source_env_pairs_by_source_name(
        param_source_name):
        interface = source_cfg.get("interface")
        if interface == "hive":
            process_hive_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        elif interface == "api":
            """To be defined later"""
            pass
        elif interface == "adls":
            process_adls_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        elif interface == "s3":
            process_s3_streams_bronze(source_cfg, spark, source_name, run_id, logger)
        else:
            logger.info(f"Unknown interface '{interface}' for source '{source_name}' — skipping...")


def process_adls_streams_bronze(source_cfg: dict, spark, source_name: str, run_id, logger):
    #to be updated so set_spark_conf_for_adls is a function
    set_spark_conf_for_adls(
        spark,
        dbutils,
        source_cfg["azure_tenant_id"],
        source_cfg["azure_storage_account_name"],
        source_cfg["dbx_secret_scope"],
        source_cfg["azure_spn_client_secret"],
        source_cfg["azure_spn_client_id"]
    )
    #make separate function
    source_file_extension = source_cfg.get("source_file_extension")
    bronze_target_path = source_cfg["layers"]["bronze"]["folder"]
    target_schema = source_cfg.get("target_schema")
    landing_path = source_cfg["landing_path"]
    print(f"landing path: {landing_path}")
    raw_folder = source_cfg["layers"]["raw"]["folder"]
    source_path = source_cfg["source_file_path"]
    raw_source_path = f"{landing_path}/{raw_folder}/{source_path}"
    bronze_target_tbl_name = source_cfg.get("bronze_target_table")
    target_table = (
        f"{target_schema}.{bronze_target_tbl_name}"
        if bronze_target_tbl_name
        else None
    )

    if not target_table:
        logger.error(f"Missing target table definition")

    logger.info(f"Starting Autoloader stream for {source_name}...")
    logger.info(f"Reading {raw_source_path}...")
    logger.info(f"Extension: {source_file_extension}.")

    if source_file_extension == "json":
        stream_df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "text")       # <-- use text
            .option("multiLine", "true")               # read entire JSON file
            .option("wholetext", "true")               # one row per file
            .option("cloudFiles.includeExistingFiles", "true")
            .option("cloudFiles.allowOverwrites", "false")
            .option("cloudFiles.useIncrementalListing", "auto")
            .option("recursiveFileLookup", "true")
            .load(raw_source_path)
            .select(
                F.lit(source_name).alias("source"),
                F.current_timestamp().alias("ingest_ts"),
                F.input_file_name().alias("source_file"),
                F.col("value").cast(StringType()).alias("data")   # raw JSON string
    )
)
        stream_df.printSchema()

    elif source_file_extension == "csv":
        stream_df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "text")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("recursiveFileLookup", "true")
            # .option("multiLine", "true")
            # .option("wholetext", "true")
            .option("cloudFiles.includeExistingFiles", "true")  # For initial load
            .option("cloudFiles.allowOverwrites", "false")
            .option("cloudFiles.useIncrementalListing", "auto")
            #   .option("cloudFiles.validateOptions", "true")
            .load(raw_source_path)
            .select(
                F.lit(source_name).alias("source"),
                F.current_timestamp().alias("ingest_ts"),
                F.input_file_name().alias("source_file"),
                F.col("value").cast(StringType()).alias("data"),
            )
        )

    stream_query = (
        stream_df.writeStream.foreachBatch(
            make_foreach_batch_writer(
                interface=source_cfg.get("interface"),
                job_run_id=run_id,
                target_table=target_table,
                target_path=f"{landing_path}/{bronze_target_path}/{target_table}",
            )
        )
        .trigger(availableNow=True)
        .option(
            "checkpointLocation",
            f"{bronze_target_path}/{target_table}/_checkpoint",
        )
        .outputMode("append")
        .start()
    )
    stream_query.awaitTermination()
    logger.info(f"Finished Autoloader stream for {source_name}...")

    if (
        "bronze_flatten_target" in source_cfg
        and source_cfg["bronze_flatten_target"] is not None
    ):
        tbl_ops = TableOperations(spark, logger, source_cfg)
        logger.info("Starting flattening bronze...")
        tbl_ops.flatten_bronze()


def process_hive_streams_bronze(source_cfg: dict, spark, source_name: str, run_id,logger):
    set_spark_conf_for_adls(
        spark,
        dbutils,
        source_cfg["azure_tenant_id"],
        source_cfg["azure_storage_account_name"],
        source_cfg["dbx_secret_scope"],
        source_cfg["azure_spn_client_secret"],
        source_cfg["azure_spn_client_id"]
    )
    cfg = get_config_values_source_hive(source_cfg)
    for table_name, table_cfg in source_cfg['tables'].items():
        source_tbl_name = table_cfg.get("source_name").format(env_name=cfg.env_mpp) if cfg.env_mpp is not None else table_cfg.get("source_name")
        source_table = f"{cfg.source_schema}.{source_tbl_name}"
        bronze_target_tbl_name = table_cfg.get("bronze_target_table")
        target_table = (
            f"{cfg.target_schema}.{bronze_target_tbl_name}"
            if bronze_target_tbl_name
            else None
        )

        if not target_table:
            logger.error("Missing target table definition for {source_tbl_name}")

        logger.info(f"Starting Autoloader stream for {source_name}, {source_table}...")

        stream_df = spark.readStream.table(source_table)
        print(f"{cfg.landing_path}{cfg.bronze_target_path}/{bronze_target_tbl_name}/_checkpoint")

        stream_query = (
            stream_df.writeStream.foreachBatch(
                make_foreach_batch_writer(
                    interface=source_cfg.get("interface"),
                    job_run_id=run_id,
                    target_table=target_table,
                    target_path=f"{cfg.landing_path}{cfg.bronze_target_path}/{bronze_target_tbl_name}",
                )
            )
            .trigger(availableNow=True)
            .option(
                "checkpointLocation",
                f"{cfg.landing_path}{cfg.bronze_target_path}/checkpoints/{bronze_target_tbl_name}/_checkpoint",
            )
            .outputMode("append")
            .start()
        )
        stream_query.awaitTermination()
        logger.info(f"Finished Autoloader stream for {source_name}, {source_table}...")

        if (
            "bronze_flatten_target" in table_cfg
            and table_cfg["bronze_flatten_target"] is not None
        ):
            table_cfg["schema"] = cfg.target_schema
            tbl_ops = TableOperations(spark, logger, table_cfg)
            logger.info("Starting flattening bronze...")    
            tbl_ops.flatten_bronze()


def get_config_values_source_hive(source_cfg):
    """Extract common configuration values from source config."""
    ConfigValues = namedtuple('ConfigValues', ['landing_path','bronze_target_path', 'tables', 'source_schema', 'target_schema', 'env', 'env_mpp','interface'])
    env = source_cfg.get("env")
    return ConfigValues(
        landing_path = source_cfg["landing_path"],
        bronze_target_path=source_cfg["layers"]["bronze"]["folder"],
        tables=source_cfg.get("tables", {}),
        source_schema=source_cfg.get("source_schema"),
        target_schema=source_cfg.get("target_schema"),
        env=env,
        env_mpp=source_cfg.get("env_name_mapping", {}).get(env),
        interface= source_cfg.get("interface")
    )

def process_s3_streams_bronze(source_cfg: dict, spark, source_name: str, run_id, logger):
    set_spark_conf_for_s3(
        spark,
        dbutils,
        source_cfg["dbx_secret_scope"], 
        source_cfg["s3_access_key_secret"], 
        source_cfg["s3_secret_key_secret"],
        source_cfg["s3_region_secret"]
    )

    set_spark_conf_for_adls(
        spark,
        dbutils,
        source_cfg["azure_tenant_id"],
        source_cfg["azure_storage_account_name"],
        source_cfg["dbx_secret_scope"],
        source_cfg["azure_spn_client_secret"],
        source_cfg["azure_spn_client_id"]
    )
    
    interface = source_cfg["interface"]
    s3_bucket = source_cfg["s3_bucket"]
    target_schema = source_cfg["target_schema"]
    bronze_target_path = source_cfg["layers"]["bronze"]["folder"]
    source_file_extension = source_cfg["source_file_extension"].lower()

    landing_path = source_cfg["landing_path"]
    tables = source_cfg.get("tables", {})

    for table_name, table_cfg in tables.items():
        source_path  =  table_cfg.get("source_path")
        bronze_target_table = table_cfg.get("bronze_target_table")

        target_table = (
            f"{target_schema}.{bronze_target_table}"
            if bronze_target_table
            else None
        )

        if not target_table:
            continue

    s3_landing_path = (
        f"s3a://{s3_bucket}/{source_path}"
        )
    schema_location = (
        f"{landing_path}/{bronze_target_path}/{source_name}/_schemas/{bronze_target_table}"
        )
    checkpoint_location = (
        f"{landing_path}/{bronze_target_path}/{source_name}/_checkpoints/{bronze_target_table}"
        )
    
    logger.info(f"Starting Autoloader stream for {source_name}...")
    logger.info(f"Reading {s3_landing_path}...")
    logger.info(f"Extension: {source_file_extension}.")

    if source_file_extension == "csv":
        stream_df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", source_file_extension)
            .option("cloudFiles.inferColumnTypes", "false") 
            .option("recursiveFileLookup", "true")
            .option("cloudFiles.includeExistingFiles", "true")  # For initial load
            .option("cloudFiles.allowOverwrites", "false")
            .option("cloudFiles.useIncrementalListing", "auto")
            .option("cloudFiles.schemaLocation", schema_location)
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("header", "true")
            .load(s3_landing_path)
            .withColumn("source", F.lit(source_name))
            .withColumn("ingest_ts", F.current_timestamp())
            .withColumn("source_file", F.input_file_name())
        )

    stream_query = (
        stream_df.writeStream.foreachBatch(
            make_foreach_batch_writer(
                interface=interface,
                job_run_id=run_id,
                target_table=f"{target_schema}.{bronze_target_table}",
                target_path=f"{landing_path}/{bronze_target_path}/{source_name}/{bronze_target_table}"
            )
        )
        .trigger(availableNow=True)
        .option("checkpointLocation", checkpoint_location)
        .outputMode("append")
        .start()
    )
    stream_query.awaitTermination()


from modules.log_utils import LogUtils
from modules.spark_utils import SparkUtils

# Test run of source
# spark = SparkUtils.get_spark_session()
# logger = LogUtils.setup_logger("test")
# c = Config(logger, "dev")
# process_by_source_name(c, spark, runid, "source_name", logger)







