"""Module that configures SparkSession."""

from pyspark.dbutils import DBUtils
from pyspark.sql import SparkSession


class SparkUtils:
    """Utility class for Spark session management."""

    @staticmethod
    def get_spark_session():
        """
        Initialize and returns a Spark session.

        Returns:
        - SparkSession: Active Spark session.
        """
        return (
            SparkSession.builder.config("spark.jars", "../libs/ngdbc-2.22.12.jar")
            .appName("DGBD Pipeline")
            .getOrCreate()
        )

    @staticmethod
    def set_access_scope(spark, logger, table_name, az_storage, sc_scope, sc_secret, sc_id):
        """Configure access scope for DBX workspace."""
        try:
            logger.info(
                f"[{table_name}]: Setting access scope for {az_storage} " f"using {sc_scope}"
            )
            dbutils = DBUtils(spark)
            service_credential_secret = dbutils.secrets.get(scope=sc_scope, key=sc_secret)
            service_credential_id = dbutils.secrets.get(scope=sc_scope, key=sc_id)

            # Set Azure storage authentication type
            spark.conf.set(f"fs.azure.account.auth.type.{az_storage}.dfs.core.windows.net", "OAuth")

            # Set OAuth provider type
            spark.conf.set(
                f"fs.azure.account.oauth.provider.type.{az_storage}" f".dfs.core.windows.net",
                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
            )

            # Set client ID
            spark.conf.set(
                f"fs.azure.account.oauth2.client.id.{az_storage}" f".dfs.core.windows.net",
                "42f7676c-f455-423c-82f6-dc2d99791af7",
            )

            # Set client secret
            spark.conf.set(
                f"fs.azure.account.oauth2.client.secret.{az_storage}" f".dfs.core.windows.net",
                service_credential_secret,
            )

            # Set client ID again (this seems redundant, might need to be reviewed)
            spark.conf.set(
                f"fs.azure.account.oauth2.client.id.{az_storage}" f".dfs.core.windows.net",
                service_credential_id,
            )

            # Set OAuth endpoint
            spark.conf.set(
                f"fs.azure.account.oauth2.client.endpoint.{az_storage}" f".dfs.core.windows.net",
                "https://login.microsoftonline.com/"
                "42f7676c-f455-423c-82f6-dc2d99791af7/oauth2/token",
            )
        except Exception as e:
            logger.error(f"An error occurred in set_access_scope: {str(e)}")
            raise e
