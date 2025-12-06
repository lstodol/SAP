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