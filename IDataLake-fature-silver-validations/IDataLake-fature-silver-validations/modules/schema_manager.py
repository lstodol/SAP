from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField
import pyspark.sql.functions as F

spark = SparkSession.builder.getOrCreate()


def ensure_bronze_target_table(logger, target_schema, target_table, path, df=None):
    if not target_schema.startswith("dgbd"):
        raise ValueError(
            f"Invalid target_table '{target_schema}', must be in dgbd schema.")

    tables = [t.name for t in spark.catalog.listTables(target_schema)]

    table_name = f"{target_schema}.{target_table}"

    if target_table not in tables:
        if df is None:
            # location = f"abfss://bronze@companylake.dfs.core.windows.net/{table}/"
            logger.info(f"Creating table {table_name} at {path}")
            spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                id BIGINT GENERATED ALWAYS AS IDENTITY,
                source STRING,
                ingest_ts TIMESTAMP,
                source_file STRING,
                data STRING
            )
            USING DELTA
            TBLPROPERTIES (
                delta.enableChangeDataFeed = true,
                delta.autoOptimize.optimizeWrite = true,
                delta.autoOptimize.autoCompact = true
            )
            LOCATION '{path}/{target_table}'
            """)
        else:
            logger.info(
                f"Creating bronze table with pre-defined schema {target_table}..."
            )

            # Strip any default values from schema
            cleaned_schema = StructType([
                StructField(f.name, f.dataType, f.nullable)
                for f in df.schema.fields
            ])

            df_clean = spark.createDataFrame(df.rdd, schema=cleaned_schema)

            writer = df_clean.write \
                .format("delta") \
                .mode("overwrite") \
                .option("mergeSchema", "true") \
                .option("path", f"{path}/{target_table}") \

            writer.saveAsTable(table_name)
