from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from datetime import datetime

class SilverPipeline:
    def __init__(self, run_id, df: DataFrame, rules: list, logger, table_cfg: dict):
        self.df = df
        self.rules = rules
        self.logger = logger
        self.table_cfg = table_cfg
        self.spark = df.sparkSession
        self.job_run_id = run_id
        self.source = table_cfg.get("source", "unknown")
        self.table_name = table_cfg.get("silver_table", "unknown")
        self.batch_time = datetime.now()
        self.error_logs = []
        self.failed_counts = {
            "missing_data": 0,
            "incorrect_format": 0,
            "duplicates": 0
        }

    def run(self) -> DataFrame:
        original_count = self.df.count()
        try:
            for rule in self.rules:
                rule_type = rule["type"]
                params = rule.get("params", {})
                method = getattr(self, f"step_{rule_type}", None)
                if method:
                    self.df = method(self.df, **params)
                else:
                    self.logger.warning(f"Unknown rule type: {rule_type}")
            self.log_summary(original_count)
            self.log_errors()
        except Exception as e:
            self.log_summary(original_count, status="fail", err_msg=str(e))
            raise
        return self.df

    def log_summary(self, original_count, status="success", err_msg=None):
        summary_df = self.spark.createDataFrame([{
            "job_run_id": self.job_run_id,
            "source": self.source,
            "table_name": self.table_name,
            "batch_time": self.batch_time,
            "total_records": original_count,
            "failed_missing_data": self.failed_counts["missing_data"],
            "failed_incorrect_format": self.failed_counts["incorrect_format"],
            "failed_duplicates": self.failed_counts["duplicates"],
            "status": status,
            "err_msg": err_msg
        }])
        summary_df.write.format("delta").mode("append").saveAsTable("dgbd.validation_summary")

    def log_errors(self):
        if not self.error_logs:
            return
        error_df = self.spark.createDataFrame(self.error_logs)
        error_df.write.format("delta").mode("append").saveAsTable("dgbd.validation_errors")

    def step_deduplicate(self, df, keys=None):
        keys = keys or self.table_cfg.get("business_key", [])
        dup_df = df.groupBy(keys).count().filter("count > 1")
        self.failed_counts["duplicates"] = dup_df.count()
        self.error_logs.extend([{
            "job_run_id": self.job_run_id,
            "source": self.source,
            "table_name": self.table_name,
            "batch_time": self.batch_time,
            "fail_type": "duplicates",
            "field_name": ",".join(keys),
            "record_id": row[keys[0]],
            "error_message": "Duplicate key combination"
        } for row in dup_df.collect()])
        return df.dropDuplicates(keys)

    def step_filter_nulls(self, df, columns):
        for col in columns:
            failed_df = df.filter(F.col(col).isNull())
            count = failed_df.count()
            self.failed_counts["missing_data"] += count
            self.error_logs
    
    def step_check_nulls(self, df, columns):
        total_failed = 0
        for col in columns:
            count = df.filter(F.col(col).isNull()).count()
            total_failed += count
            self.logger.info(f"Column '{col}' has {count} nulls")
        self.failed_counts["missing_data"] += total_failed
        return df