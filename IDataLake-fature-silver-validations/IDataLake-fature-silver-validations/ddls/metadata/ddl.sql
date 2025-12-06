CREATE TABLE IF NOT EXISTS dgbd.load_history (
    job_run_id STRING,
    source STRING,
    load_type STRING,
    source_file STRING,
    batch_time TIMESTAMP,
    record_count BIGINT,
    batch_id BIGINT,
    status STRING,
    err_msg STRING
)
USING DELTA
LOCATION 'abfss://{container_name}@{account_name}.dfs.core.windows.net/metadata/load_history/'
;

CREATE TABLE IF NOT EXISTS dgbd.validation_summary (
  job_run_id STRING,
  source STRING,
  table_name STRING,
  batch_time TIMESTAMP,
  total_records BIGINT,
  failed_missing_data BIGINT,
  failed_incorrect_format BIGINT,
  failed_duplicates BIGINT,
  status STRING,
  err_msg STRING
)
USING DELTA
LOCATION 'abfss://{container_name}@{account_name}.dfs.core.windows.net/metadata/validation_summary/'
;

CREATE TABLE IF NOT EXISTS dgbd.validation_errors (
  job_run_id STRING,
  source STRING,
  table_name STRING,
  batch_time TIMESTAMP,
  fail_type STRING,         -- e.g. "missing_data", "incorrect_format", "duplicates"
  field_name STRING,        -- the column that failed
  record_id STRING,         -- unique ID or business key
  error_message STRING      -- optional details
)
USING DELTA
LOCATION 'abfss://{container_name}@{account_name}.dfs.core.windows.net/metadata/validation_errors/'
;

