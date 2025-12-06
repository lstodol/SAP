import pyspark.sql.functions as F
from pyspark.sql.types import LongType, StringType
from pyspark.sql import SparkSession


def make_foreach_batch_writer(interface: str,
                              job_run_id: str,
                              target_table: str,
                              metadata_table: str = "dgbd.load_history",
                              target_path: str = None):

    def log_and_write_to_delta(batch_df, batch_id):
        print(f"Starting batch {batch_id} processing...")

        if batch_df is None or batch_df.rdd.isEmpty():
            print(f"Batch {batch_id} is empty. Skipping.")
            return

        try:
            # Subsequent batches → append with schema evolution
            writer = (batch_df.write
                      .format("delta")
                      .mode("append")
                      .option("mergeSchema", "true")
                      .option("delta.columnMapping.mode", "name")
                      .option("delta.feature.allowColumnDefaults", "supported")
                      .option("path", target_path) 
                      .saveAsTable(target_table))

            status = "success"
            error_message = None

        except Exception as e:
            status = "fail"
            print(f"Failed to write data for batch {batch_id}: {e}.")
            error_message = str(e)

        try:
            # Add status and error message before aggregation (for fails)
            enriched_df = batch_df \
                .withColumn("job_run_id", F.lit(job_run_id)) \
                .withColumn("load_type", F.lit(interface)) \
                .withColumn("batch_time", F.current_timestamp()) \
                .withColumn("batch_id", F.lit(batch_id).cast(LongType())) \
                .withColumn("status", F.lit(status)) \
                .withColumn("err_msg", F.lit(error_message))

            if "source_file" not in enriched_df.columns:
                enriched_df = enriched_df.withColumn(
                    "source_file",
                    F.lit(None).cast(StringType()))

            metadata_df = (enriched_df.groupBy(
                "source", "source_file", "job_run_id", "load_type",
                "batch_time", "batch_id", "status", "err_msg").agg(
                    F.count("*").cast(LongType()).alias("record_count")))

            metadata_df.write \
                .format("delta") \
                .mode("append") \
                .saveAsTable(metadata_table)

        except Exception as meta_error:
            print(
                f"Failed to write metadata for batch {batch_id}: {meta_error}.")

        # Optional: re-raise to stop stream
        if status == "fail":
            raise RuntimeError(
                f"Failed to write data in batch {batch_id}: {error_message}.")

    return log_and_write_to_delta
