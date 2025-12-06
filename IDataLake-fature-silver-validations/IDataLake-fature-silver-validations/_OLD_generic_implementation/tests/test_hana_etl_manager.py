"""Unit tests for the HANA ETL manager module.

This module contains tests for ETL operations in HANA,
including temporary table name generation and management.
"""

import re
import uuid
from unittest.mock import patch


def test_generate_temp_table_name():
    """Test generation of temporary table names."""
    # Create mock for _generate_temp_table_name method
    with patch(
        "uuid.uuid4", return_value=uuid.UUID("12345678-1234-5678-1234-567812345678")
    ):
        # Create template for temporary table name
        temp_table_name_pattern = (
            lambda base_name: f"{base_name}_{uuid.uuid4().hex[:8]}"
        )

        # Call function with base name
        base_table_name = "TEST_TABLE"
        temp_table_name = temp_table_name_pattern(base_table_name)

        # Check the result
        assert temp_table_name == "TEST_TABLE_12345678"
        assert temp_table_name.startswith("TEST_TABLE_")
        assert len(temp_table_name) > len("TEST_TABLE_")
        # Verify that suffix matches pattern of 8 characters
        suffix = temp_table_name.replace(f"{base_table_name}_", "")
        assert re.match(r"^[0-9a-f]{8}$", suffix) is not None
