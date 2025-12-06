# Databricks notebook source
# MAGIC %md
# MAGIC # Load config
# MAGIC
# MAGIC Load configuration for environment, layer and tables
# MAGIC
# MAGIC ## Variables
# MAGIC active_table_list_to_run - list of table configuration
# MAGIC

# COMMAND ----------

# Widgets
dbutils.widgets.text("env", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("layer", "")
# input from for each loop
dbutils.widgets.text("input", "")


env = dbutils.widgets.get("env")
run_id = dbutils.widgets.get("job_run_id")
run_layer = dbutils.widgets.get("layer")
for_each_item = dbutils.widgets.get("input")

# COMMAND ----------

import json
import pyspark.sql.functions as F

from pyspark.sql.types import StringType
from modules.spark_utils import SparkUtils
from modules.log_utils import LogUtils
from modules.schema_manager import ensure_bronze_target_table
from modules.secrets_manager import set_spark_conf_for_adls
from modules.bronze_load_manager import make_foreach_batch_writer

spark = SparkUtils.get_spark_session()
logger = LogUtils.setup_logger("03_load_data_intraday", dbutils=dbutils)

if not env:
    msg = "Missing env parameter value"
    logger.error(msg)
    raise ValueError(msg)

if not run_layer:
    msg = "Missing layer parameter value"
    logger.error(msg)
    raise ValueError(msg)

# sources_conf = json.loads(dbutils.jobs.taskValues.get(taskKey = '02_load_config', key = "active_table_list_to_run"))
# dbutils.notebook.exit(json.dumps(active))

# logger.info(f"Configuration file entry:")
# logger.info(for_each_item)

# intraday_sources = [s for s in source_conf if s.get("schedule_group") == "intraday" and s.get("interface") == "azure_adls"]

# for source_conf in intraday_sources:
source_conf = json.loads(for_each_item)
source_name = source_conf["name"]

if source_conf.get("schedule_group") == "intraday" and source_conf.get("interface") == "azure_adls":

    set_spark_conf_for_adls(
        spark,
        dbutils,
        source_conf["azure_tenant_id"],
        source_conf["azure_storage_account_name"],
        source_conf["service_credential_scope"],
        source_conf["service_credential_secret"],
        source_conf["service_credential_id"],
    )
    
    solution_name = source_conf["solution_name"]
    landing_path = source_conf["landing_path"]
    raw_folder = source_conf["raw_folder"]
    bronze_folder = source_conf["bronze_folder"]
    source_path = source_conf["source_path"]

    target_schema = source_conf["target_schema"]
    target_table = source_conf["target_table"]
    target_schema_table = f"{target_schema}.{target_table}"

    raw_source_path = f"{landing_path}/{raw_folder}/{source_path}"
    bronze_path = f"{landing_path}/{bronze_folder}"
    bronze_target_path = f"{bronze_path}/{target_table}"

    metadata_table = source_conf["metadata_table"]

    source_file_extension = source_conf["source_file_extension"]

    ensure_bronze_target_table(logger, target_schema, target_table, bronze_path)

    logger.info(f"Starting Autoloader stream for {source_name}")
    logger.info(f"Reading {raw_source_path}")
    logger.info(f"Extension {source_file_extension}")

    if source_file_extension == "json":

        df = (
            spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format", "text")
                .option("cloudFiles.inferColumnTypes", "false")
                .option("multiLine", "true")
                .option("wholetext", "true")
                .option("cloudFiles.includeExistingFiles", "true")  # For initial load
                .option("cloudFiles.allowOverwrites", "false")
                .option("cloudFiles.useIncrementalListing", "auto")
                .option("recursiveFileLookup", "true")
                #   .option("cloudFiles.validateOptions", "true")
                .load(raw_source_path)
                .select(
                    F.lit(source_name).alias("source"),
                    F.current_timestamp().alias("ingest_ts"),
                    F.input_file_name().alias("source_file"),
                    F.col("value").cast(StringType()).alias("data")
                )
        )

    elif source_file_extension == "csv":
        df = (
            spark.readStream
                .format("cloudFiles")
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
                    F.col("value").cast(StringType()).alias("data")
                )
        )
    

    stream_query = (
        df.writeStream
          .foreachBatch(make_foreach_batch_writer(              
              source_conf.get("interface"),
              run_id,
              target_schema_table
          ))
          .trigger(availableNow=True)
          .option("checkpointLocation", f"{bronze_target_path}/_checkpoint")
          .outputMode("append")
          .start()
    )

    # Temp - logs each batch into file history table
    # def log_file_history(batch_df, batch_id):
    #     file_counts = (batch_df.groupBy("source", "source_file")
    #                     .agg(F.count("*").alias("record_count"))
    #                     .withColumn("load_type", F.lit("intraday"))
    #                     .withColumn("batch_time", F.current_timestamp())
    #                     .withColumn("batch_id", F.lit(batch_id)))
    #     file_counts.write.mode("append").format("delta").saveAsTable(metadata_table)

    # # Runs an additional stream just for metadata
    # (df.writeStream
    #     .foreachBatch(log_file_history)
    #     .option("checkpointLocation", f"{raw_source_path}/_checkpoint_meta")
    #     .start())
    
else:
    logger.info(f"{source_name} skipped as it's not intraday")
