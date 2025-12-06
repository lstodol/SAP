# Databricks notebook source
# MAGIC %md
# MAGIC # Set root path for Python modules

# COMMAND ----------

import sys
import os

root_path = dbutils.widgets.get("root_path")
root_path_files = f"/Workspace{root_path}/files/"
# print(root_path_files)
# print(os.path.abspath(root_path_files))

sys.path.append(os.path.abspath(root_path_files))