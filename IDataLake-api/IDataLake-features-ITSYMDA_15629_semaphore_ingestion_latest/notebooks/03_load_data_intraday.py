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

%run ./00_set_root_path
# COMMAND ----------

dbutils.widgets.text("job_run_id", "")
# input from for each loop
dbutils.widgets.text("input", "")
dbutils.widgets.text("env", "")

run_id = dbutils.widgets.get("job_run_id")
for_each_source = dbutils.widgets.get("input")
env = dbutils.widgets.get("env")

# COMMAND ----------

from modules.spark_utils import SparkUtils
from modules.log_utils import LogUtils
from modules.load_operations import process_by_source_name
from config.config_loader import Config

spark = SparkUtils.get_spark_session()
logger = LogUtils.setup_logger("03_load_data_intraday")

if not env:
    msg = "Missing env parameter value"
    logger.error(msg)
    raise ValueError(msg)


# COMMAND ----------

configuration = Config(logger, env)
process_by_source_name(configuration, spark, run_id, for_each_source, logger)
