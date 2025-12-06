def generate_stream_paths(raw_path: str, table_name: str) -> dict:
    """
    Generates schema and checkpoint paths based on provided parameters.
    """
    return {
        "schema_location": f"{raw_path}/AutoLoader/_schemas/{table_name}",
        "checkpoint_location": f"{raw_path}/AutoLoader/_checkpoints/{table_name}"
    }