import os
import subprocess
from pyspark.sql import SparkSession
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

user_name = w.current_user.me().user_name

import sys
sys.path.append(f"/Workspace/Users/{user_name}/IDataLake")

def install_package(path: str):
    """Install the repo as an editable package"""
    print(f"Installing local package from {path}...")
    result = subprocess.run(
        ["pip", "install", "-e", path],
        check=True,
        capture_output=True,
        text=True
    )
    print(result.stdout)
    print("Installation complete.")

def main():
    package_path = f"/Workspace/Users/{user_name}/IDataLake"
    install_package(package_path)

    # Optional: Log or confirm restart needed
    print("Restart the Python kernel if running interactively.")

if __name__ == "__main__":
    main()
