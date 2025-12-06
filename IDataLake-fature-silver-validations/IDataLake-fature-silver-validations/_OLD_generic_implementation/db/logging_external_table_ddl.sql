%sql
CREATE EXTERNAL TABLE IF NOT EXISTS cxsd.generic_output_logs(
  timestamp STRING,
  level STRING,
  message STRING
)
USING CSV
OPTIONS (
  header 'false',
  delimiter '^^',
  inferSchema 'true'
)
LOCATION 'dbfs:/CDI/E2EDP/generic_loader/**';