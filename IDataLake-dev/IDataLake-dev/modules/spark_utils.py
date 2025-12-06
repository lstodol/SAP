"""Module that configures SparkSession."""

from pyspark.sql import SparkSession


class SparkUtils:
    """Utility class for Spark session management."""

    @staticmethod
    def get_spark_session():
        """
        Initialize and returns a Spark session.

        Returns:
        - SparkSession: Active Spark session.
        """
        return (
            SparkSession.builder.config("spark.jars", "ngdbc-2.22.12.jar")
            .appName("DGBD Pipeline")
            .getOrCreate()
        )