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
 
# Widgets
dbutils.widgets.text("env", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("layer", "")
 
env = dbutils.widgets.get("env")
run_id = dbutils.widgets.get("job_run_id")
run_layer = dbutils.widgets.get("layer")
 
# COMMAND ----------
 
from modules.spark_utils import SparkUtils
from modules.log_utils import LogUtils
from config.config_loader import Config
 
spark = SparkUtils.get_spark_session()
logger = LogUtils.setup_logger("02_load_config", dbutils=dbutils)
 
if not env:
    msg = "Missing env parameter value"
    logger.error(msg)
    raise ValueError(msg)
 
 
# COMMAND ----------
 
configuration = Config(logger, env)
active_sources = configuration.get_active_names()
 
dbutils.jobs.taskValues.set(
    key = "active_sources_to_run",
    value = active_sources
)
 