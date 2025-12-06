from pyspark.dbutils import DBUtils
import logging

class StorageManager:
    @staticmethod
    def mount_storage(
        spark,
        logger,
        mount_point,
        storage_account,
        container,
        scope,
        key,
    ):
        try:
            dbutils = DBUtils(spark)

            # Only mount if the mount point doesn't already exist
            existing_mounts = dbutils.fs.mounts()
            if not any(m.mountPoint == mount_point for m in existing_mounts):
                source = (
                    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
                )
                configs = {
                    f"fs.azure.account.key."
                    f"{storage_account}.dfs.core.windows.net": dbutils.secrets.get(scope, key)
                }
                dbutils.fs.mount(
                    source=source,
                    mount_point=mount_point,
                    extra_configs=configs,
                )
                logger.info(f"[StorageManager]: Successfully mounted {mount_point}")
            else:
                logger.info(
                    f"[StorageManager]: Mount point {mount_point} already exists"
                )
        except Exception as e:
            logger.error(
                f"[StorageManager]: Failed to mount storage {mount_point}: {e}"
            )
            raise
