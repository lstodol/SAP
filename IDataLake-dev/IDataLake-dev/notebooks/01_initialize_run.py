# Databricks notebook source
# MAGIC %md
# MAGIC # Initialize run
# MAGIC
# MAGIC Initialize spark, logger and all necessary things for the pipeline

# COMMAND ----------

%run ./00_set_root_path
# COMMAND ----------

dbutils.widgets.text("env", "")
dbutils.widgets.text("job_run_id", "")

env = dbutils.widgets.get("env")
run_id = dbutils.widgets.get("job_run_id")

# COMMAND ----------

from modules.spark_utils import SparkUtils
from modules.log_utils import LogUtils
from pyspark.dbutils import DBUtils

# Spark and Logger
spark = SparkUtils.get_spark_session()
logger = LogUtils.setup_logger("01_initialize_run", dbutils=dbutils)

logger.info(f"Initialization completed with run_id: {run_id}, env: {env}.")

