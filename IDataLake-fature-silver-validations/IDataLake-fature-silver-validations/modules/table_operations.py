"""Module for delta and full load logic."""
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, ArrayType, MapType, StringType
import pyspark.sql.functions as F

class TableOperations:
    """Contains methods for full and increment Delta Lake operations."""

    def __init__(self, spark: SparkSession, logger, table_config: dict):
        self.spark = spark
        self.logger = logger
        self.table_config = table_config
        # self.table_name = table_config["table_name"]
        # self.table_path = table_config["table_path"]
    
    def flatten_bronze(self):
        """Flatten bronze table"""

        source_table = f"{self.table_config['schema']}.{self.table_config['bronze_target_table']}"
        target_table = f"{self.table_config['schema']}.{self.table_config['bronze_flatten_target']}"
        json_column = self.table_config.get("json_col", None)

        transpose = self.table_config.get("transpose", None)    
        if transpose:
            key_columns = transpose.get("key", None)
            pivot_column = transpose.get("transpose_cols", None)
            value_columns =  transpose.get("value_cols", None)
            agg_func = transpose.get("agg_func", None)
   
        print(source_table)
        bronze_df = self.spark.read.table(source_table)
        flattend_bronze = TableOperations.flatten_json_table(bronze_df, json_column)

        # """Save flattened bronze table"""
        # # transpose_bronze = transpose_table(flattened_bronze, key_columns, pivot_column, value_columns, agg_func)
        # print(key_columns, pivot_column, value_columns, agg_func)

        flattend_bronze.write.option("mergeSchema", "true").option("delta.feature.allowColumnDefaults", "supported").mode("overwrite").saveAsTable(target_table)

    @staticmethod
    def flatten_json_table(df, json_column_name="data", array_columns=None, max_depth=10):
        """
        Generic function to recursively flatten JSON data with nested arrays
        
        Args:
            df: Input DataFrame with JSON column
            json_column_name: Name of the column containing JSON data
            array_columns: List of column names that contain arrays to be exploded
                        If None, will auto-detect array columns
            max_depth: Maximum recursion depth to prevent infinite loops
        
        Returns:
            Flattened DataFrame
        """
        
        def detect_array_columns(schema, prefix=""):
            """Recursively detect all array columns in schema"""
            array_cols = []
            for field in schema:
                field_name = f"{prefix}.{field.name}" if prefix else field.name
                if isinstance(field.dataType, ArrayType):
                    array_cols.append(field_name)
                    # Also check if array elements have nested arrays
                    if isinstance(field.dataType.elementType, StructType):
                        nested_arrays = detect_array_columns(field.dataType.elementType.fields, field_name)
                        array_cols.extend(nested_arrays)
                elif isinstance(field.dataType, StructType):
                    nested_arrays = detect_array_columns(field.dataType.fields, field_name)
                    array_cols.extend(nested_arrays)
            return array_cols
        
        def has_nested_arrays(df_to_check):
            """Check if DataFrame has any array columns"""
            for field in df_to_check.schema:
                if isinstance(field.dataType, ArrayType):
                    return True
                elif isinstance(field.dataType, StructType):
                    for nested_field in field.dataType.fields:
                        if isinstance(nested_field.dataType, ArrayType):
                            return True
            return False
        
        def explode_arrays_recursively(df_input, depth=0):
            """Recursively explode all arrays in the DataFrame"""
            if depth >= max_depth:
                print(f"Warning: Maximum recursion depth {max_depth} reached.")
                return df_input
                
            # Find array columns in current DataFrame
            array_cols_found = []
            for field in df_input.schema:
                if isinstance(field.dataType, ArrayType):
                    array_cols_found.append(field.name)
            
            if not array_cols_found:
                return df_input
            
            # Process each array column
            result_df = df_input
            for array_col in array_cols_found:
                print(f"Exploding array column: {array_col} at depth {depth}.")
                
                # Explode the array
                result_df = result_df.select(
                    "*",
                    F.explode(F.col(array_col)).alias(f"exploded_{array_col}")
                ).drop(array_col)
                
                # Check what type the exploded column is
                exploded_col_name = f"exploded_{array_col}"
                exploded_schema = result_df.select(exploded_col_name).schema[0].dataType
                
                if isinstance(exploded_schema, MapType):
                    # Handle map type - convert map to columns
                    sample_data = result_df.select(exploded_col_name).limit(1000).collect()
                    all_keys = set()
                    
                    for row in sample_data:
                        map_data = row[0]
                        if map_data is not None:
                            all_keys.update(map_data.keys())
                    
                    key_list = sorted(list(all_keys))
                    
                    for key in key_list:
                        new_col_name = f"{array_col}_{key}"  # Prefix with original array name
                        result_df = result_df.withColumn(
                            new_col_name, 
                            F.col(exploded_col_name)[key]
                        )
                    
                    # Remove the exploded column
                    result_df = result_df.drop(exploded_col_name)
                    
                elif isinstance(exploded_schema, StructType):
                    # Handle struct type - flatten struct fields
                    for field in exploded_schema.fields:
                        new_col_name = f"{array_col}_{field.name}"  # Prefix with original array name
                        result_df = result_df.withColumn(
                            new_col_name,
                            F.col(f"{exploded_col_name}.{field.name}")
                        )
                    
                    # Remove the exploded column
                    result_df = result_df.drop(exploded_col_name)
                    
                else:
                    # Simple data type, just rename the column
                    result_df = result_df.withColumnRenamed(exploded_col_name, array_col)
            
            # Check if we still have arrays and recurse if needed
            if has_nested_arrays(result_df):
                result_df = explode_arrays_recursively(result_df, depth + 1)
            
            return result_df
        
        # Step 1: Parse JSON if it's stored as string
        if df.schema[json_column_name].dataType == StringType():
            # Use a more flexible schema or infer it
            sample_json = df.select(json_column_name).first()[0]
            inferred_schema = spark.read.json(spark.sparkContext.parallelize([sample_json])).schema
            df_parsed = df.withColumn("parsed_json", F.from_json(F.col(json_column_name), inferred_schema))
        else:
            df_parsed = df.withColumn("parsed_json", F.col(json_column_name))
        
        # Step 2: Flatten the parsed JSON structure
        parsed_fields = df_parsed.select("parsed_json.*").schema
        
        # Create base DataFrame with flattened top-level fields
        select_exprs = [F.col(c) for c in df.columns if c != json_column_name]  # Original columns
        
        for field in parsed_fields:
            select_exprs.append(F.col(f"parsed_json.{field.name}").alias(field.name))
        
        df_flattened = df_parsed.select(*select_exprs)
        
        # Step 3: Recursively explode all arrays
        df_final = explode_arrays_recursively(df_flattened)
        
        return df_final

    @staticmethod
    def transpose_table(df, key_columns, pivot_column, value_columns, agg_func="first"):
        """
        Generic function to transpose/pivot a DataFrame while preserving all other columns
        
        Args:
            df: Input DataFrame to transpose
            key_columns: List of column names to group by (these become the row identifiers)
            pivot_column: Column name whose values become new column headers
            value_columns: List of column names containing values to be transposed
                        Can be a single column name (string) or list of column names
            agg_func: Aggregation function to use when multiple values exist for same key/pivot combo
                    Options: "first", "last", "sum", "avg", "max", "min", "collect_list"
        
        Returns:
            Transposed DataFrame with all original columns preserved
        """
        
        # Handle single value column
        if isinstance(value_columns, str):
            value_columns = [value_columns]
        
        # Validate inputs
        all_columns = set(df.columns)
        missing_key_cols = set(key_columns) - all_columns
        missing_value_cols = set(value_columns) - all_columns
        
        if pivot_column not in all_columns:
            raise ValueError(f"Pivot column '{pivot_column}' not found in DataFrame columns: {list(all_columns)}")
        
        if missing_key_cols:
            raise ValueError(f"Key columns {list(missing_key_cols)} not found in DataFrame.")
            
        if missing_value_cols:
            raise ValueError(f"Value columns {list(missing_value_cols)} not found in DataFrame.")
        
        # Identify all columns that should be preserved
        transpose_columns = set(value_columns + [pivot_column])
        other_columns = [col for col in df.columns if col not in transpose_columns and col not in key_columns]
        
        # Get aggregation function
        agg_functions = {
            "first": F.first,
            "last": F.last, 
            "sum": F.sum,
            "avg": F.avg,
            "max": F.max,
            "min": F.min,
            "collect_list": F.collect_list
        }
        
        if agg_func not in agg_functions:
            raise ValueError(f"Unsupported aggregation function: '{agg_func}'. Supported: {list(agg_functions.keys())}.")
        
        agg_fn = agg_functions[agg_func]
        
        # Handle multiple value columns
        if len(value_columns) == 1:
            # Simple pivot with single value column
            result_df = (df
                        .groupBy(*key_columns)
                        .pivot(pivot_column)
                        .agg(agg_fn(value_columns[0])))
            
            # If we have other columns to preserve, get them separately and join
            if other_columns:
                # Get other columns aggregated by key columns
                other_agg_exprs = []
                for other_col in other_columns:
                    other_agg_exprs.append(agg_fn(other_col).alias(other_col))
                
                if other_agg_exprs:  # Only aggregate if we have expressions
                    other_df = (df
                            .groupBy(*key_columns)  
                            .agg(*other_agg_exprs))
                    
                    # Join with pivoted data
                    result_df = other_df.join(result_df, on=key_columns, how="left")
            
        else:
            # Multiple value columns case
            # Start with base data containing key columns and other columns
            if other_columns:
                other_agg_exprs = []
                for other_col in other_columns:
                    other_agg_exprs.append(agg_fn(other_col).alias(other_col))
                
                if other_agg_exprs:
                    base_df = (df
                            .groupBy(*key_columns)
                            .agg(*other_agg_exprs))
                else:
                    base_df = df.select(*key_columns).distinct()
            else:
                base_df = df.select(*key_columns).distinct()
            
            # For each value column, create pivoted columns and join
            for value_col in value_columns:
                pivoted_single = (df
                                .groupBy(*key_columns)
                                .pivot(pivot_column)
                                .agg(agg_fn(value_col)))
                
                # Rename pivoted columns to include the original value column name
                rename_exprs = []
                for col_name in pivoted_single.columns:
                    if col_name in key_columns:
                        rename_exprs.append(F.col(col_name))
                    else:
                        # This is a pivoted column, rename it
                        new_name = f"{value_col}_{col_name}"
                        rename_exprs.append(F.col(col_name).alias(new_name))
                
                pivoted_single = pivoted_single.select(*rename_exprs)
                
                # Join with base
                base_df = base_df.join(pivoted_single, on=key_columns, how="left")
            
            result_df = base_df
        
        return result_df
  
# marketo = spark.sql("""select * from dgbd.marketo_streamdata_ep""")
# a=flatten_json_table(marketo)
# #a=flatten_specific_json(marketo)
# display(a)
# a.write.mode("overwrite").saveAsTable("dgbd.marketo_streamdata_ep_flattened")
    



