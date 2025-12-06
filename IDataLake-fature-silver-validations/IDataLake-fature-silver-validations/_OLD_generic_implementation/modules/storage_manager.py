from pyspark.dbutils import DBUtils
import logging

class StorageManager:
    @staticmethod
    def mount_storage(spark, logger, mount_point, storage_account, container, scope, key):
        try:
            dbutils = DBUtils(spark)
            if not any(m.mountPoint == mount_point for m in dbutils.fs.mounts()):
                source = f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
                configs = {
                    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net": dbutils.secrets.get(scope, key)
                }
                dbutils.fs.mount(source=source, mount_point=mount_point, extra_configs=configs)
                logger.info(f"[StorageManager]: Successfully mounted {mount_point}")
            else:
                logger.info(f"[StorageManager]: Mount point {mount_point} already exists")
        except Exception as e:
            logger.error(f"[StorageManager]: Failed to mount storage {mount_point}: {str(e)}")
            raise