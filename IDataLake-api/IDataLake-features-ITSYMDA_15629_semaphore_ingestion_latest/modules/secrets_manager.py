def set_spark_conf_for_adls(spark, dbutils, azure_tenant_id, account_name, dbx_secret_scope, azure_spn_client_secret, azure_spn_client_id):
    
    tenant_id = dbutils.secrets.get(scope=dbx_secret_scope,key=azure_tenant_id)
    spn_client_secret = dbutils.secrets.get(scope=dbx_secret_scope,key=azure_spn_client_secret)
    spn_client_id = dbutils.secrets.get(scope=dbx_secret_scope,key=azure_spn_client_id)

    spark.conf.set(f"fs.azure.account.auth.type.{account_name}.dfs.core.windows.net", "OAuth")
    spark.conf.set(f"fs.azure.account.oauth.provider.type.{account_name}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
    spark.conf.set(f"fs.azure.account.oauth2.client.secret.{account_name}.dfs.core.windows.net", spn_client_secret)
    spark.conf.set(f"fs.azure.account.oauth2.client.id.{account_name}.dfs.core.windows.net", spn_client_id)
    spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{account_name}.dfs.core.windows.net", f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")


def set_spark_conf_for_s3(spark, dbutils, dbx_secret_scope, s3_access_key, s3_secret_key, s3_region):
    """
    dbx_secret_scope    : name of the Databricks secret scope with AWS creds
    s3_access_key       : secret key in that scope for AWS_ACCESS_KEY_ID
    s3_secret_key       : secret key in that scope for AWS_SECRET_ACCESS_KEY
    """
    s3_access_key = dbutils.secrets.get(scope=dbx_secret_scope, key=s3_access_key)
    s3_secret_key = dbutils.secrets.get(scope=dbx_secret_scope, key=s3_secret_key)
    s3_region = dbutils.secrets.get(scope=dbx_secret_scope, key=s3_region)

    spark.conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    spark.conf.set("fs.s3a.access.key", s3_access_key)
    spark.conf.set("fs.s3a.secret.key", s3_secret_key)
    spark.conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    spark.conf.set("fs.s3a.endpoint.region", s3_region)
    spark.conf.set("fs.s3a.endpoint", "s3.amazonaws.com")