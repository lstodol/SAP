# Databricks notebook source
# DBTITLE 1,Retrieve Parameters
dbutils.widgets.dropdown("param_environment", "dev", ["dev", "prod"], "1. Environment")
dbutils.widgets.text("param_secret_name", "", "2. Secret Name")
dbutils.widgets.text("param_secret_key", "", "3. Secret Key")
dbutils.widgets.text("param_pat_token", "", "4. Personal Access Token")

environment = dbutils.widgets.get("param_environment")
secret_name = dbutils.widgets.get("param_secret_name")
secret_key = dbutils.widgets.get("param_secret_key")
pat_token = dbutils.widgets.get("param_pat_token")

secret_scope = "TEST_DGBD_SCOPE" if environment == "dev" else "PROD_DGBD_SCOPE"

# COMMAND ----------

# DBTITLE 1,Perform API Call
import requests

print("Getting Dbx Workspace URL and Access Token from the current context...")

workspace_url = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiUrl().get()
)
access_token = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
)

url = f"{workspace_url}/api/2.0/secrets/put"

headers = {"Authorization": f"Bearer {access_token}"}

data = {
    "scope": secret_scope,
    "key": secret_name,
    "string_value": secret_key
}

response = requests.post(url, headers=headers, json=data)

if response.status_code == 200:
    print(
        f"Secret '{secret_name}' created/updated successfully in scope: {secret_scope}."
    )
else:
    print(
        f"Failed to create secret: '{secret_name}': {response.status_code} - {response.text}"
    )
