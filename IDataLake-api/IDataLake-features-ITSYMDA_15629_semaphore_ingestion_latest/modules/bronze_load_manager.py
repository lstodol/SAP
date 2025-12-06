import logging
import re
import pyspark.sql.functions as F
from pyspark.sql.types import LongType, StringType
from pyspark.sql import SparkSession, DataFrame


# ============================================================================================
# HELPER FUNCTIONS: Metadata handling, metadata enrichment, write utilities
# ============================================================================================


def _ensure_metadata_table_exist(spark, metadata_table: str):
    """Ensure the metadata table exist."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {metadata_table}
        USING DELTA
        TBLPROPERTIES (
            delta.columnMapping.mode = 'name',
            delta.autoOptimize.optimizeWrite = 'true',
            delta.autoOptimize.autoCompact = 'true'
        )
    """)


def _ensure_target_table_exists(spark, target_table):
    """Create a delta table if it doesn't exist, with enhanced properties."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        USING DELTA
        TBLPROPERTIES (
            delta.columnMapping.mode = 'name',
            delta.enableChangeDataFeed = 'true',
            delta.autoOptimize.optimizeWrite = 'true',
            delta.autoOptimize.autoCompact = 'true',
            delta.feature.allowColumnDefaults = 'supported'
        )
    """)


def _determine_write_mode(load_type: str | None) -> str:
    return "append" if not load_type or load_type.lower() == "append" else "overwrite"


def _enrich_with_metadata(
    df,
    interface,
    job_run_id,
    batch_id,
    status,
    error_message,
    load_type=None,
    source_table=None,
):
    df = (
        df.withColumn("job_run_id", F.lit(job_run_id))
          .withColumn("load_type", F.lit(load_type or interface))
          .withColumn("batch_time", F.current_timestamp())
          .withColumn("batch_id", F.lit(batch_id).cast(LongType()))
          .withColumn("status", F.lit(status))
          .withColumn("error_message", F.lit(error_message or ""))
    )

    if "source_file" not in df.columns:
        df = df.withColumn("source_file", F.lit(source_table).cast(StringType()))
    if "source" not in df.columns:
        df = df.withColumn("source", F.lit(source_table).cast(StringType()))

    return df


def _write_target_batch(
    spark: SparkSession,
    batch_df,
    target_table: str,
    mode: str,
    logger: logging.Logger,
):
    try:
        _ensure_target_table_exists(spark, target_table)

        writer = (
            batch_df.write
            .format("delta")
            .mode(mode)
            .option("mergeSchema", "true")
        )
        if mode == "overwrite":
            writer = writer.option("overwriteSchema", "true")

        writer.saveAsTable(target_table)

        logger.info(f"Delta write succeeded for target_table: {target_table}.")

        return "success", None
    except Exception as e:
        logger.error(f"Delta write failed for target_table: {target_table}: {e}", exc_info=True)
        return "fail", str(e)


def _write_metadata_batch(
    enriched_df,
    metadata_table: str,
    target_table: str,
    logger: logging.Logger,
):
    try:
        metadata_df = (
            enriched_df.groupBy(
                "source",
                "source_file",
                "job_run_id",
                "load_type",
                "batch_time",
                "batch_id",
                "status",
                "error_message",
            ).agg(F.count("*").cast(LongType()).alias("record_count"))
        )

        metadata_df.write \
            .format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable(metadata_table)

        logger.info(f"Metadata write succeeded for target_table: {target_table}")
    except Exception as meta_error:
        logger.error(
            f"Metadata write failed for target_table: {target_table}. Error: {meta_error}", exc_info=True
        )


# ====================================================================================
# DATA PROCESSING ENTRY POINTS: Batch and Streaming Write Interfaces
# ====================================================================================

def make_foreach_batch_writer(
    spark: SparkSession,
    interface: str,
    job_run_id: str,
    target_table: str,
    metadata_table: str,
    load_type: str | None = None,
    logger: logging.Logger = ...,
):
    """
    Return a foreachBatch function that writes to a Delta target and logs metadata.
    """
    _ensure_metadata_table_exist(spark, metadata_table)
    mode = _determine_write_mode(load_type)

    def log_and_write_to_delta(batch_df: DataFrame, batch_id: int):
        logger.info(
            f"[STREAM] Starting batch {batch_id} for target_table: {target_table} | mode: {mode} | job_run_id: {job_run_id}."
        )

        if batch_df is None or batch_df.rdd.isEmpty():
            logger.info(f"[STREAM] Batch {batch_id} for target_table: {target_table} is empty. Skipping...")
            return

        status, error_message = _write_target_batch(
            spark=spark,
            batch_df=batch_df,
            target_table=target_table,
            mode=mode,
            logger=logger,
        )

        enriched_df = _enrich_with_metadata(
            batch_df,
            interface,
            job_run_id,
            batch_id,
            status,
            error_message,
            load_type,
        )

        _write_metadata_batch(
            enriched_df=enriched_df,
            metadata_table=metadata_table,
            target_table=target_table,
            logger=logger,
        )

        if status == "fail":
            raise RuntimeError(
                f"Failed to write data in batch {batch_id} for {target_table}: {error_message}."
            )

    return log_and_write_to_delta


def log_and_write_batch(
    spark: SparkSession,
    df: DataFrame,
    interface: str,
    job_run_id: str,
    target_table: str,
    metadata_table: str,
    source_table: str | None = None,
    clustering_col: str | None = None,
    logger: logging.Logger = ...,
    load_type: str = "overwrite"
):
    """
    Write a full (non-streaming) DataFrame to a Delta table and log metadata.
    """
    logger.info(
        f"[BATCH] Starting dataframe processing... "
        f"Source_table: {source_table}, target_table: {target_table} | job_run_id: {job_run_id}."
    )

    assert load_type in ["overwrite", "append"], "load_type must be either 'overwrite' or 'append'."

    if df is None or df.rdd.isEmpty():
        logger.info(f"[BATCH] Dataframe {source_table} is empty. Skipping further actions...")
        return

    _ensure_metadata_table_exist(spark, metadata_table)

    try:
        _ensure_target_table_exists(spark, target_table)

        writer = (
            df.write
            .format("delta")
            .mode(load_type)
            .option("mergeSchema", "true")
        )

        if clustering_col and clustering_col in df.columns:
            writer = writer.clusterBy(clustering_col)

        writer.saveAsTable(target_table)

        status = "success"
        error_message = None
        logger.info(f"[BATCH] Successfully wrote {source_table} to {target_table}.")

    except Exception as e:
        status = "fail"
        error_message = str(e)
        logger.error(
            f"[BATCH] Failed to write data for {target_table} from {source_table}: {e}",
            exc_info=True,
        )

    enriched_df = _enrich_with_metadata(
        df,
        interface,
        job_run_id,
        batch_id=1,
        status=status,
        error_message=error_message,
        load_type="overwrite",
        source_table=source_table,
    )

    _write_metadata_batch(
        enriched_df=enriched_df,
        metadata_table=metadata_table,
        target_table=target_table,
        logger=logger,
    )

    if status == "fail":
        raise RuntimeError(f"Failed to write {source_table}: {error_message}")