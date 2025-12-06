# Databricks notebook source
# DBTITLE 1,Input Parameters
dbutils.widgets.dropdown(
    "param_job_name",
    "dgbd_etl_intraday_all",
    ["create_dbx_secret", "dgbd_etl_intraday_all"],
    "1. Job Name",
)
dbutils.widgets.dropdown("param_environment", "dev", ["dev", "prod"], "2. Environment")
dbutils.widgets.text("param_cluster_name", "DGBD", "3. Cluster Name")
dbutils.widgets.text("param_max_concurrent_runs", "1", "4. Max Concurrent Job Runs")
dbutils.widgets.text("param_timeout_seconds", "43200", "5. Job Timeout (Seconds)")
dbutils.widgets.text("param_max_retries", "3", "6. Job Retries")

# COMMAND ----------

# DBTITLE 1,Retrieve Parameters
import os

job_name = dbutils.widgets.get("param_job_name").lower()
environment = dbutils.widgets.get("param_environment").lower()
cluster_name = dbutils.widgets.get("param_cluster_name")
max_concurrent_runs = dbutils.widgets.get("param_max_concurrent_runs")
timeout_seconds = dbutils.widgets.get("param_timeout_seconds")
job_retries = dbutils.widgets.get("param_max_retries")

print(f"job_name            : {job_name}")
print(f"environment         : {environment}")
print(f"cluster_name        : {cluster_name}")
print(f"max_concurrent_runs : {max_concurrent_runs}")
print(f"timeout_seconds     : {timeout_seconds}")
print(f"job_retries         : {job_retries}")


current_dir = os.getcwd()
root_dir = os.path.dirname(os.path.dirname(current_dir)) + "/utils"

notebook_path = (
    root_dir + "/notebooks/" + job_name if job_name == "create_dbx_secret" else None
)

# COMMAND ----------

# DBTITLE 1,Lookup ClusterId & Define JSON Payload
import json
import requests


dbx_instance = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiUrl().get()
)
access_token = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
)


def get_cluster_id(cluster_name):
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
    }

    response = requests.get(f"{dbx_instance}/api/2.1/clusters/list", headers=headers)

    if response.status_code == 200:
        clusters = response.json().get("clusters", [])
        for cluster in clusters:
            if cluster["cluster_name"] == cluster_name:
                print(f"Using Cluster ID: {cluster['cluster_id']}")
                return cluster["cluster_id"]
        print(f"No cluster found with the name: {cluster_name}")
    else:
        print(f"Failed to get cluster: {response.json()}")

    return None


cluster_id = get_cluster_id(cluster_name)

headers = {
    "Authorization": f"Bearer {access_token}",
    "Content-Type": "application/json",
}


def get_existing_jobs(headers):
    response = requests.get(f"{dbx_instance}/api/2.1/jobs/list", headers=headers)
    if response.status_code == 200:
        return response.json().get("jobs", [])
    else:
        print(f"Failed to list jobs: {response.json()}")
        return []


def get_job_id_by_name(job_name):
    jobs = get_existing_jobs(headers)
    for job in jobs:
        if job["settings"]["name"] == job_name:
            return job["job_id"]
    return None


def create_job_payload(cluster_id, notebook_path):
    max_runs = int(max_concurrent_runs)
    retries = int(job_retries)
    timeout = int(timeout_seconds)
    queuing = max_runs > 1

    if job_name == "create_dbx_secret":
        payload = {
            "name": job_name,
            "existing_cluster_id": cluster_id,
            "timeout_seconds": timeout,
            "max_concurrent_runs": max_runs,
            "max_retries": retries,
            "min_retry_interval_millis": 600,
            "notebook_task": {
                "task_key": f"run_{job_name}",
                "notebook_path": notebook_path,
                "base_parameters": {
                    "param_environment": environment,
                    "param_secret_name": "",
                    "param_secret_key": "",
                    "param_pat_token": "",
                },
            },
            "enable_queuing": queuing,
        }

    elif job_name == "dgbd_etl_intraday_all":

        notification_recipients = [
            "girish.ramachandrappa@sap.com",
            "geethanjali.juneja@sap.com",
            "nitin.singh03@sap.com",
            "manuel.osterbauer@sap.com",
            "andreas.rudolf@sap.com",
            "ardhendu.karna@sap.com",
        ]

        payload = {
            "name": job_name,
            "description": "Ingest & process all active DGDB sources.",
            "email_notifications": {
                "on_failure": notification_recipients,
                "no_alert_for_skipped_runs": True,
            },
            "schedule": {
                "quartz_cron_expression": "11 0 1 * * ?",
                "timezone_id": "UTC",
                "pause_status": "UNPAUSED",
            },
            "timeout_seconds": timeout,
            "max_concurrent_runs": max_runs,
            "tasks": [
                {
                    "task_key": "01_initialize",
                    "run_if": "ALL_DONE",
                    "notebook_task": {
                        "notebook_path": "notebooks/01_initialize_run",
                        "source": "GIT",
                    },
                    "existing_cluster_id": cluster_id,
                },
                {
                    "task_key": "02_load_config",
                    "depends_on": [{"task_key": "01_initialize"}],
                    "run_if": "ALL_SUCCESS",
                    "notebook_task": {
                        "notebook_path": "notebooks/02_load_config",
                        "base_parameters": {"layer": "bronze"},
                        "source": "GIT",
                    },
                    "existing_cluster_id": cluster_id,
                },
                {
                    "task_key": "For_each_entry_in_config",
                    "depends_on": [{"task_key": "02_load_config"}],
                    "run_if": "ALL_SUCCESS",
                    "for_each_task": {
                        "inputs": "{{tasks.02_load_config.values.active_sources_to_run}}",
                        "concurrency": 4,
                        "task": {
                            "task_key": "03_load_data_intraday",
                            "run_if": "ALL_SUCCESS",
                            "notebook_task": {
                                "notebook_path": "notebooks/03_load_data_intraday",
                                "base_parameters": {
                                    "layer": "bronze",
                                    "item": "{{item}}",
                                    "input": "{{input}}",
                                },
                                "source": "GIT",
                            },
                            "existing_cluster_id": cluster_id,
                        },
                    },
                },
            ],
            "tags": {"DATA_AREA": "DGBD"},
            "git_source": {
                "git_url": "https://github.wdf.sap.corp/ITMarketing/IDataLake.git",
                "git_provider": "gitHub",
                "git_branch": "main" if environment == "prod" else "dev",
            },
            "enable_queuing": queuing,
            "parameters": [
                {"name": "env", "default": environment},
                {"name": "job_run_id", "default": "{{job.run_id}}"},
            ],
        }

    return payload

# COMMAND ----------

# DBTITLE 1,Create/Update Workflow
payload = create_job_payload(cluster_id, notebook_path)
job_id = get_job_id_by_name(job_name)

if job_id:
    update_payload = {"job_id": job_id, "new_settings": payload}
    response = requests.post(
        f"{dbx_instance}/api/2.1/jobs/reset",
        headers=headers,
        data=json.dumps(update_payload),
    )
    print(
        f"Job '{job_name}' updated." if response.status_code == 200 else response.text
    )
else:
    response = requests.post(
        f"{dbx_instance}/api/2.1/jobs/create",
        headers=headers,
        data=json.dumps(payload),
    )
    print(
        f"Job '{job_name}' created." if response.status_code == 200 else response.text
    )
