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

env = dbutils.widgets.get("env")
run_id = dbutils.widgets.get("job_run_id")
run_layer = dbutils.widgets.get("layer")

# COMMAND ----------

from modules.spark_utils import SparkUtils
from modules.log_utils import LogUtils
from modules._OLD_config_loader import ConfigLoader

spark = SparkUtils.get_spark_session()
logger = LogUtils.setup_logger("02_load_config", dbutils=dbutils)

if not env:
    msg = "Missing env parameter value"
    logger.error(msg)
    raise ValueError(msg)

if not run_layer:
    msg = "Missing layer parameter value"
    logger.error(msg)
    raise ValueError(msg)


config_loader = ConfigLoader(logger, "./config")

envs = config_loader.load_environments_config()
env_config = next((e for e in envs if e['environment_prefix'] == env and e['is_active']), None)

layers = config_loader.load_layers_config()
layer_config = next((layer for layer in layers if layer['layer_name'] == run_layer and layer['is_active']), None)

if layer_config is None:
    logger.error(f"Layer {run_layer} not found or not active.")
    raise RuntimeError(f"Layer {run_layer} not found or not active.")

tables = config_loader.load_layer_source_configs(layer_config)

if tables is None or len(tables) == 0:
    logger.error(f"No active tables for layer {run_layer}.")

active_table_list_to_run = [
    {**env_config, **layer_config, **t}
    for t in tables if t["is_active"]
]

for active_table in active_table_list_to_run:
    # Filling the params
    active_table["landing_path"] = active_table["landing_path"].format(**active_table)
    active_table["metadata_table"] = active_table["metadata_table"].format(**active_table)


dbutils.jobs.taskValues.set(
    key = "active_table_list_to_run", 
    value = active_table_list_to_run
)
# dbutils.notebook.exit(json.dumps(active))
