"""Configure logging rules."""

import logging
from datetime import datetime


class PartitionedFSHandler(logging.Handler):
    """Custom logging handler partitioned by date."""

    def __init__(self, dbutils, base_path: str, name: str):
        """
        Initialize the handler to write logs to DBFS with daily partitioning.

        Parameters:
        - dbutils (DBUtils): Instance of DBUtils for file system operations.
        - base_path (str): Base path in DBFS where logs will be stored.
        """
        super().__init__()
        self.dbutils = dbutils
        self.base_path = base_path
        self.name = name

    def emit(self, record: logging.LogRecord):
        """
        Write a log record to the appropriate partitioned file.

        Parameters:
        - record (LogRecord): The log record to be written.
        """
        try:
            # Format the log entry
            log_entry = self.format(record) + "\n"

            # Determine the current date for partitioning
            date_partition = datetime.now().strftime("%Y-%m-%d")

            # Path to the log file for the current date
            log_file_path = f"{self.base_path}/{date_partition}/{self.name}_log.csv"
            file_path = f"dbfs:{log_file_path}"

            # Attempt to read the existing content
            try:
                existing_content = self.dbutils.fs.head(file_path, 1000000)
            except Exception:
                # If the file doesn't exist, initialize with an empty string
                existing_content = ""

            # Combine existing content with the new log entry
            updated_content = existing_content + log_entry

            # Write the updated content back to the file
            self.dbutils.fs.put(file_path, updated_content, overwrite=True)

        except Exception as e:
            logging.error(f"Error writing log to DBFS: {str(e)}.")
            self.handleError(record)


class LogUtils:
    """Utility class for setting up application-wide logging."""

    @staticmethod
    def setup_logger(name: str, dbutils=None, base_path: str = "/Workspace/Shared/DGBD/logs/main_log", optional_params: dict = {}):
        """
        Configure the logger with a specific name.

        Parameters:
        - name (str): Name of the logger.
        - dbutils (DBUtils, optional): DBUtils instance for DBFS logging
        - base_path (str, optional): Base path in DBFS for storing logs.
          Required if dbutils is provided.

        Returns:
        - Logger: Configured logger instance.
        """
        logger = logging.getLogger(name)
        logger.setLevel(logging.INFO)

        # Clear existing handlers to avoid duplicates
        if logger.hasHandlers():
            logger.handlers.clear()

        # Add StreamHandler for standard output
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(
            logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
        )
        logger.addHandler(stream_handler)

        # Add PartitionedFSHandler for DBFS logging if configured
        if dbutils and base_path:
            fs_handler = PartitionedFSHandler(dbutils, base_path, name)
            fs_handler.setFormatter(logging.Formatter("%(asctime)s^^%(levelname)s^^%(message)s"))
            logger.addHandler(fs_handler)

        return logger
    
    @staticmethod
    def log_success(logger, run_id: str, source_name: str, table_name: str, msg: str):
        logger.info(f"[SUCCESS] source: {source_name} | table: {table_name} | run_id: {run_id}  | {msg}")

    @staticmethod
    def log_failure(logger, run_id: str, source_name: str, table_name: str, msg: str, exception: Exception = None):
        if exception:
            logger.error(f"[FAILURE] source: {source_name} | table: {table_name} | {msg} | run_id: {run_id} | Exception: {str(exception)}", exc_info=True)
        else:
            logger.error(f"[FAILURE] source: {source_name} | table: {table_name} | run_id: {run_id} | {msg}")
