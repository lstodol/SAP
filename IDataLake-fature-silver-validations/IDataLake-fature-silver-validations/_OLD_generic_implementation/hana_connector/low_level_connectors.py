"""Low level jdbc and spark connectors."""

import logging

from hdbcli import dbapi
from pyspark.sql import DataFrame


class HanaJdbcWriter:
    """
    A utility class for performing insert operations into SAP HANA.

    This clаss is designed to handle DataFrame-to-HANA insertions efficiently by
    leveraging the JDBC interface. It supports configurable batch sizes, write modes,
    and includes detailed logging for monitoring operations.

    Key Features:
    - Simplifies writing Spark DataFrames to HANA tables using JDBC.
    - Supports write modes like "append" and "overwrite".
    - Configurable batch size for efficient data transfer.
    - Automatic logging of operations, including start, success, and errors.

    Usage example:
        writer = HanaJdbcWriter(
            host="hana_host",
            port=30015,
            user="username",
            password="password"
        )

        writer.write_to_table(
            df=my_dataframe,
            table_name="MY_TABLE",
            mode="overwrite",
            batch_size=500
        )
    """

    def __init__(
        self,
        spark,
        host: str,
        port: int,
        user: str,
        password: str,
        driver: str = "com.sap.db.jdbc.Driver",
    ):
        """
        Initialize HanaJdbcWriter with connection settings for HANA.

        :param spark: SparkSession object
        :param host: Hostname or IP address of the HANA server.
        :param port: Port number of the HANA server.
        :param user: Username for HANA authentication.
        :param password: Password for HANA authentication.
        :param driver: JDBC driver class for HANA.
        """
        self.spark = spark
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.driver = driver

        # Build the JDBC URL based on the host and port
        self.jdbc_url = f"jdbc:sap://{self.host}:{self.port}"

        # Configure logging
        self.logger = logging.getLogger(__name__)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )

    def write_to_table(
        self,
        df: DataFrame,
        table_name: str,
        mode: str = "append",
        batch_size: int = 1000,
    ):
        """
        Write a DataFrame to a HANA table via JDBC with logging.

        :param df: DataFrame to be written.
        :param table_name: Name of the target table in HANA.
        :param mode: Write mode (e.g., "append", "overwrite", etc.).
        :param batch_size: Batch size for the write operation.
        """
        try:
            self.logger.info(
                f"Starting write operation to table '{table_name}' with mode "
                f"'{mode}' and batch size {batch_size}."
            )

            (
                df.write.format("jdbc")
                .option("url", self.jdbc_url)
                .option("dbtable", table_name)
                .option("user", self.user)
                .option("password", self.password)
                .option("driver", self.driver)
                .option("batchsize", str(batch_size))
                .mode(mode)
                .save()
            )

            self.logger.info(f"Data successfully written to table '{table_name}'.")
        except Exception as e:
            self.logger.error(f"Error writing to table '{table_name}': {e}", exc_info=True)
            raise


class HanaSqlExecutor:
    """
    A low-level class for executing SQL queries on HANA using hdbcli.

    This class is designed for higher-level abstractions to use a single method:
    execute(). It automatically handles connection management through the use of a
    context manager.

    Usage example:
        executor = HanaSqlExecutor(
            host="host",
            port=30015,
            user="user",
            password="password"
        )
        with executor as e:
            e.execute(sql)

    Key Features:
    - No need to manually connect or disconnect.
    - Ensures the connection is properly closed after execution.
    - Supports standard SQL operations using hdbcli.
    """

    def __init__(self, host: str, port: int, user: str, password: str):
        """
        Initialize the executor with connection settings for HANA.

        :param host: Hostname or IP address of the HANA server.
        :param port: Port number of the HANA server.
        :param user: Username for HANA authentication.
        :param password: Password for HANA authentication.
        """
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.connection = None

        # Configure logging
        self.logger = logging.getLogger(__name__)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )

    def __connect(self):
        """Establish a connection to the HANA database."""
        try:
            self.logger.info("Connecting to HANA database.")
            self.connection = dbapi.connect(
                address=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
            )
            self.logger.info("Connection to HANA database established.")
        except Exception:
            self.logger.error("Failed to connect to HANA database.", exc_info=True)
            raise

    def __disconnect(self):
        """Close the connection to the HANA database."""
        if self.connection:
            try:
                self.connection.close()
                self.logger.info("Connection to HANA database closed.")
            except Exception:
                self.logger.error("Failed to close HANA database connection.", exc_info=True)
                raise

    def execute(self, sql: str):
        """
        Execute a SQL query on the HANA database.

        :param sql: The SQL query to execute.
        :return: The result of the query (if applicable).
        """
        if not self.connection:
            raise RuntimeError("No active connection to HANA database. Call 'connect()' first.")

        try:
            self.logger.info(f"Executing SQL: {sql}")
            cursor = self.connection.cursor()
            cursor.execute(sql)

            # Fetch results for SELECT queries
            if cursor.description:
                result = cursor.fetchall()
                self.logger.info(f"Query executed successfully. Fetched {len(result)} rows.")
                return result
            else:
                self.logger.info("Query executed successfully.")
                return None
        except Exception:
            self.logger.error(f"Failed to execute SQL: {sql}", exc_info=True)
            raise

    def __enter__(self):
        """Connect to db."""
        self.__connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Disconnect from db."""
        self.__disconnect()
