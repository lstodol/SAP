%sql
CREATE EXTERNAL TABLE IF NOT EXISTS cxsc.generic_metadata(
    job_run_id STRING,
    target_system STRING,
    target_table_name STRING,
    source_table_name STRING,
    load_type STRING,
    highwater_mark STRING,
    job_status STRING,
    schema_version STRING,
    operation STRING,
    operation_pattern STRING,
    start_ts TIMESTAMP,
    end_ts TIMESTAMP
)
USING DELTA
PARTITIONED BY (target_system, target_table_name)
LOCATION 'dbfs:/CDI/E2EDP/generic_metadata/**';