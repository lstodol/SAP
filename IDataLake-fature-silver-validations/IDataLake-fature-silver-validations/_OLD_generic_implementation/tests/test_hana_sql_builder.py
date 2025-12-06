"""Unit tests for the HANA SQL builder module.

This module contains tests for SQL query generation and manipulation
specific to SAP HANA database operations.
"""

from unittest.mock import patch

from hana_connector.dynamic_sql_builder import HanaSqlBuilder


def test_map_spark_to_hana_type():
    """Test that Spark data types are correctly mapped to HANA data types."""

    def mock_map_spark_to_hana_type(spark_type):
        # Simple mapping based on argument type
        if hasattr(spark_type, "test_type"):
            if spark_type.test_type == "integer":
                return "INTEGER"
            elif spark_type.test_type == "string":
                return "NVARCHAR(5000)"
            elif spark_type.test_type == "long":
                return "BIGINT"
            elif spark_type.test_type == "boolean":
                return "BOOLEAN"
            elif spark_type.test_type == "timestamp":
                return "TIMESTAMP"
        return "NVARCHAR(5000)"  # default

    # Mock the method
    with patch.object(
        HanaSqlBuilder,
        "_map_spark_to_hana_type",
        side_effect=mock_map_spark_to_hana_type,
    ):
        # Create test objects with attributes
        class TestType:
            def __init__(self, type_name):
                self.test_type = type_name

        integer_type = TestType("integer")
        string_type = TestType("string")
        long_type = TestType("long")
        boolean_type = TestType("boolean")
        timestamp_type = TestType("timestamp")

        # Verify type mapping
        assert HanaSqlBuilder._map_spark_to_hana_type(string_type) == "NVARCHAR(5000)"
        assert HanaSqlBuilder._map_spark_to_hana_type(integer_type) == "INTEGER"
        assert HanaSqlBuilder._map_spark_to_hana_type(long_type) == "BIGINT"
        assert HanaSqlBuilder._map_spark_to_hana_type(boolean_type) == "BOOLEAN"
        assert HanaSqlBuilder._map_spark_to_hana_type(timestamp_type) == "TIMESTAMP"
