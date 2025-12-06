from functools import reduce
import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType, ArrayType, StringType, MapType
import json

def extract_subterms(json_str) -> dict[str, str]:

    term_data = json.loads(json_str)
    hierarchies = term_data["terms"][0]["term"]["hierarchy"]
    hierarchy_dict = {hierarchy["name"]: hierarchy for hierarchy in hierarchies}
    if "Narrower Term" not in hierarchy_dict:
        return {}
    sub_terms = hierarchy_dict["Narrower Term"]["fields"]
    subterm_dict = {sub_term["field"]["name"]: sub_term["field"]["id"] for sub_term in sub_terms}
    return subterm_dict

class TableOperations:
    """Contains methods for full and incremental Delta Lake operations."""

    @staticmethod
    def clean_column_name(column_name: str):
        return column_name.replace(".", "_")

    def __init__(self, spark: SparkSession, logger, table_config: dict):
        self.spark = spark
        self.logger = logger
        self.table_config = table_config

    def flatten_bronze(self):
        """Flatten bronze table and optionally transpose it."""
        source_table = f"{self.table_config['target_path']}.{self.table_config['bronze_target']}"
        target_table = f"{self.table_config['target_path']}.{self.table_config['bronze_flatten_target']}"

        json_column = self.table_config.get("json_col", "data")
        transpose_cfg = self.table_config.get("transpose", {})
        key_columns = transpose_cfg.get("key")
        pivot_column = transpose_cfg.get("transpose_cols")
        value_columns = transpose_cfg.get("value_cols")
        agg_func = transpose_cfg.get("agg_func", "first")

        bronze_df = self.spark.read.table(source_table)
        schema_type = self.table_config.get("schema_type")

        if not schema_type:
            self.logger.info("No schema type specified, defaulting to static.")
            schema_type = "static"

        if schema_type == "static":
            flattened_df = self.flatten_json_table_deep(bronze_df, json_column)
        elif schema_type == "dynamic":
            flattened_df = self.flatten_json_table_by_fields(source_table, json_column)
        elif schema_type == "explode_semaphore": 
            flattened_df = self.flatten_json_table_explode_semaphore(bronze_df, json_column)
        else:
            self.logger.error(f"Invalid schema type detected for flattening: {schema_type}.")
            raise ValueError(f"Invalid schema type detected for flattening: {schema_type}.")

        # Code block relevant to allow transposition (if configured in sources.yml config)
        if all([key_columns, pivot_column, value_columns]):
            self.logger.info("Applying transpose logic to flattened DataFrame.")
            flattened_df = self.transpose_table(
                flattened_df, key_columns, pivot_column, value_columns, agg_func
            )

        self.logger.info("Writing flattened dataframe started...")
        
        flattened_df.write \
            .option("mergeSchema", "true") \
            .option("delta.feature.allowColumnDefaults", "supported") \
            .mode("overwrite") \
            .saveAsTable(target_table)
        
        self.logger.info("Flattened dataframe successfully written.")


    def flatten_json_table_explode_semaphore(self, df: DataFrame, json_column: str):

        # naive, itearative implementation, good enought for MVP
        #TODO: rewrite, possibl to explode parametrized by a jsonpath of a collectiona and list of field names 

        extract_subterms_udf = F.udf(extract_subterms, MapType(StringType(), StringType()))
        df = df.withColumn("extracted_collection", extract_subterms_udf(F.col(json_column)))
        df = df.select("*", F.explode_outer("extracted_collection").alias("subterm_name", "subterm_id"))
        return df.drop("extracted_collection")
        

    def flatten_json_table_by_fields(self, source_table: str, json_column: str):
        """Flattens JSON structure in a DataFrame by extracting known fields."""
        # This is a quick solution. Columns should be moved to configuration file
        columns = [
            'Action',
            'Form:FormName',
            'Form:FormLanguage',
            'Form:WebSite',
            'Form:WebSiteID',
            'Form:Kana',
            'FormData:FirstName',
            'FormData:LastName',
            'FormData:LeadID',
            'FormData:FirstNameHira',
            'FormData:LastNameHira',
            'FormData:Country',
            'FormData:Region',
            'FormData:City',
            'FormData:AddressLine1',
            'FormData:PostalCode',
            'FormData:Email',
            'FormData:Phone',
            'FormData:CompanyName',
            'FormData:RelationshipToSAP',
            'FormData:Department',
            'FormData:Industry',
            'FormData:Function',
            'FormData:ContactSalesRep',
            'FormData:SAPID',
            'FormData:ClientID',
            'FormData:InquiryType',
            'FormData:CampaignID',
            'FormData:CampaignCode',
            'FormData:URL',
            'FormData:Referrer',
            'FormData:EmailOptIn',
            'FormData:PhoneOptIn',
            'FormData:Newsletter',
            'FormData:WTAChecked',
            'FormData:SubmissionDate',
            'FormData:UrlID',
            'FormData:RESPONSE_SOURCE',
            'FormData:AAM_ID',
            'FormData:YY1_M_CAMPAIGN_SOURCE',
            'FormData:CurrentPTTID',
            'FormData:PreviousPTTID',
            'FormData:CrmAccountID',
            'FormData:FirmographicDataSource',
            'FormData:ContactChannelPreference',
            'FormData:mkto_trk',
            'InputParameters:WelcomeTrialEmailFrom',
            'InputParameters:OfferName',
            'InputParameters:EULAVersion',
            'InputParameters:TrialName',
            'InputParameters:sapcom_trial_guid',
            'InputParameters:IA_REASON',
            'InputParameters:IA_TYPE',
            'InputParameters:ASSET_TYPE',
            'InputParameters:SOURCE_SYSTEM',
            'InputParameters:ASSET_ID',
            'InputParameters:ASSET_NAME',
            'InputParameters:ASSET_URL',
            'InputParameters:AssetType',
            'InputParameters:AEM_GUID',
            'InputParameters:InquiryType',
            'InputParameters:WelcomeTrialEmailSubject',
            'InputParameters:OfferingID',
            'InputParameters:InteractionSync',
            'InputParameters:url_id',
            'InputParameters:CampaignID',
            'InputParameters:CampaignCode',
            'InputParameters:CampaignName',
            'InputParameters:SourceURL',
            'InputParameters:SOURCE_URL_2',
            'InputParameters:SOURCE_URL_3',
            'InputParameters:INTEREST_ITEM',
            'InputParameters:DefaultCampaignCode',
            'InputParameters:COMM_MEDIUM',
            'InputParameters:ProcessContactInquiryOnHybris',
            'InputParameters:SMC_CAMPAIGN_ID',
            'InputParameters:REFERRAL_URL',
            'InputParameters:InteractionContentSubject',
            'InputParameters:SOURCE_SYSTEM_FIRST',
            'InputParameters:TRIAL_DATA_TYPE',
            'InputParameters:YY1_FOLLOW_UP_EXCEPTN_MIA',
            'InputParameters:SYSTEM_ID',
            'FormDataOptional:IMSID',
            'FormDataOptional',
            'Visitor:VisitorID',
            'Visitor:InitialURL',
            'Visitor:CampaignLandingPage',
            'Visitor:IPAddress',
            'Tracking:SubmissionID',
            'Tracking:SubmissionSource',
            'Products',
            'Metadata:products',
            'Newsletters:categoryId',
            'Newsletters:subscribe'
        ]
        
        # This can be changed to pyspark code
        query = f'''with x as (
            select
                parse_json({json_column}) as val,
                *
            from {source_table}
            )
            select
            *,
            {", ".join((f"x.val:{c} as {c.replace(':', '_')}" for c in columns))}
            from x'''

        df = self.spark.sql(query).drop(json_column, 'val')
        
        # Just to have data type string instead of variant
        df = df.select(*[F.col(col).cast(StringType()) for col in df.columns])

        return df

    def flatten_json_table(self, df: DataFrame, json_column_name="data") -> DataFrame:
        """
        Flattens nested JSON structures in a DataFrame column, including deeply nested structs,
        but not arrays. Parses the JSON column and recursively flattens any nested structs.
        """

        def infer_json_schema(sample_json: str) -> StructType:
            try:
                return self.spark.read.json(
                    self.spark.sparkContext.parallelize([sample_json])
                ).schema
            except Exception as e:
                raise ValueError(f"Failed to infer JSON schema: {e}")

        def flatten_struct(df_input: DataFrame, prefix="") -> DataFrame:
            """Recursively flattens all nested struct columns in a DataFrame."""
            flat_cols = []
            nested_structs = []

            for field in df_input.schema.fields:
                col_name = field.name
                full_name = f"{prefix}{col_name}" if prefix else col_name
                dtype = field.dataType

                if isinstance(dtype, StructType):
                    nested_structs.append((col_name, full_name))
                else:
                    flat_cols.append(F.col(full_name).alias(full_name.replace(".", "_")))

            df_flat = df_input.select(*flat_cols)

            for col_name, full_name in nested_structs:
                try:
                    nested_df = df_input.select(F.col(col_name + ".*"))
                except Exception as e:
                    raise ValueError(f"Failed to expand {full_name}: {e}")

                nested_flat = flatten_struct(nested_df, prefix=full_name + ".")
                df_flat = df_flat.join(nested_flat)

            return df_flat

        # Step 1: Parse JSON column into struct
        if isinstance(df.schema[json_column_name].dataType, StringType):
            sample = df.select(json_column_name).filter(F.col(json_column_name).isNotNull()).first()
            if not sample:
                raise ValueError(f"No non-null values found in column '{json_column_name}' to infer schema.")
            schema = infer_json_schema(sample[0])
            df = df.withColumn("__parsed_json", F.from_json(F.col(json_column_name), schema))
        else:
            df = df.withColumn("__parsed_json", F.col(json_column_name))

        # Step 2: Flatten the parsed JSON column
        base_cols = [F.col(c) for c in df.columns if c != json_column_name and c != "__parsed_json"]
        flattened_json = flatten_struct(df.select("__parsed_json.*"))

        # Step 3: Combine and return
        return df.select(*base_cols).join(flattened_json)


    def flatten_json_table_deep(self, df: DataFrame, json_column: str, separator: str = "_", max_depth: int = 10) -> DataFrame:
        """
        Flatten a JSON string column in a DataFrame without requiring a predefined schema.
        First parses the JSON string, then iteratively flattens all nested structs and arrays.

        Parameters:
        -----------
        df : DataFrame
            Input DataFrame containing the JSON string column.

        json_column : str
            Name of the column containing JSON string data.

        separator : str, optional
            Separator to use between nested field names (default: "_").

        max_depth : int, optional
            Maximum number of iterations to prevent infinite loops (default: 10).

        Returns:
        --------
        DataFrame
            Flattened DataFrame with all nested fields expanded to top-level columns.
        """

        def has_struct_or_array_columns(schema):
            """Check if schema contains any struct or array columns."""
            for field in schema.fields:
                if isinstance(field.dataType, (StructType, ArrayType)):
                    return True
            return False

        # Check if the column exists
        if json_column not in df.columns:
            self.logger.error(f"Column '{json_column}' not found in DataFrame")
            raise ValueError(f"Column '{json_column}' not found in DataFrame")

        field_type = df.schema[json_column].dataType

        # If it's a string type, parse it as JSON
        if field_type.simpleString() == 'string':
            self.logger.info(f"Column '{json_column}' is a string type, parsing as JSON")

            # Take a sample row to infer schema
            sample_json = df.select(json_column).filter(F.col(json_column).isNotNull()).first()
            if sample_json is None:
                self.logger.error(f"No non-null values found in column '{json_column}'")
                raise ValueError(f"No non-null values found in column '{json_column}'")

            json_str = sample_json[0]
            self.logger.info(f"Inferring schema from JSON string (first 200 chars): {str(json_str)[:200]}...")

            # Infer schema
            inferred_schema = self.spark.read.json(
                self.spark.sparkContext.parallelize([json_str])
            ).schema
            self.logger.info(f"Inferred schema: {inferred_schema}")

            # Parse the JSON into a struct column
            parsed_col_name = f"{json_column}_parsed"
            df = df.withColumn(parsed_col_name, F.from_json(F.col(json_column), inferred_schema))

            # Drop original and rename
            df = df.drop(json_column)
            json_column = parsed_col_name
            self.logger.info(f"JSON string parsed successfully into struct column: {json_column}")

        # Expand top-level struct column
        if json_column in df.columns:
            field_type = df.schema[json_column].dataType
            if isinstance(field_type, StructType):
                self.logger.info(f"Expanding initial struct column: {json_column}")

                # Build select expressions
                select_exprs = []

                # Keep all other columns
                for field in df.schema.fields:
                    if field.name != json_column:
                        select_exprs.append(F.col(field.name))

                # Expand JSON struct
                for nested_field in field_type.fields:
                    col_name = TableOperations.clean_column_name(f"{nested_field.name}")
                    select_exprs.append(
                        F.col(json_column).getField(nested_field.name).alias(col_name)
                    )

                df = df.select(*select_exprs)

        # Iteratively flatten all remaining struct and array columns
        iteration = 0
        while has_struct_or_array_columns(df.schema) and iteration < max_depth:
            self.logger.info(f"Flattening iteration {iteration + 1}")

            # Identify struct and array columns
            struct_cols = [
                field.name for field in df.schema.fields
                if isinstance(field.dataType, StructType)
            ]
            array_cols = [
                field.name for field in df.schema.fields
                if isinstance(field.dataType, ArrayType)
            ]

            self.logger.info(f"Found {len(struct_cols)} struct columns to flatten: {struct_cols}")
            self.logger.info(f"Found {len(array_cols)} array columns to flatten: {array_cols}")

            select_exprs = []

            for field in df.schema.fields:
                if field.name in struct_cols:
                    # Expand struct fields
                    for nested_field in field.dataType.fields:
                        new_name = TableOperations.clean_column_name(
                            f"{field.name}{separator}{nested_field.name}"
                        )
                        select_exprs.append(
                            F.col(field.name).getField(nested_field.name).alias(new_name)
                        )
                elif field.name in array_cols:
                    # Explode array columns
                    new_name = TableOperations.clean_column_name(field.name)
                    df = df.withColumn(new_name, F.explode_outer(F.col(field.name)))
                    select_exprs.append(F.col(new_name))
                else:
                    # Preserve other columns
                    select_exprs.append(
                        F.col(field.name).alias(TableOperations.clean_column_name(field.name))
                    )

            df = df.select(*select_exprs)
            iteration += 1

        if iteration >= max_depth:
            self.logger.warning(f"Reached maximum depth of {max_depth} iterations. Some nested structures may remain.")
        else:
            self.logger.info(f"Flattening complete after {iteration} iterations.")

        self.logger.info(f"Final DataFrame has {len(df.columns)} columns.")
        return df

    def transpose_table(
        self,
        df: DataFrame,
        key_columns: list[str],
        pivot_column: str,
        value_columns: list[str] | str,
        agg_func: str = "first"
    ) -> DataFrame:
        """
        Transpose a DataFrame by pivoting specified value columns.

        Parameters:
        -----------
        df : DataFrame
            Input DataFrame to transpose.

        key_columns : list[str]
            Columns that form the grouping keys.

        pivot_column : str
            Column whose unique values will become column names.

        value_columns : list[str] | str
            Columns whose values will be transposed.

        agg_func : str, optional
            Aggregation function to apply (default: "first").

        Returns:
        --------
        DataFrame
            Transposed DataFrame.
        """
        if isinstance(value_columns, str):
            value_columns = [value_columns]

        all_columns = set(df.columns)

        if pivot_column not in all_columns:
            raise ValueError(f"Pivot column '{pivot_column}' not found.")

        if missing := set(key_columns) - all_columns:
            raise ValueError(f"Missing key columns: {missing}")

        if missing := set(value_columns) - all_columns:
            raise ValueError(f"Missing value columns: {missing}")

        agg_map = {
            "first": F.first,
            "last": F.last,
            "sum": F.sum,
            "avg": F.avg,
            "max": F.max,
            "min": F.min,
            "collect_list": F.collect_list
        }

        if agg_func not in agg_map:
            raise ValueError(f"Unsupported agg_func '{agg_func}'. Choose from {list(agg_map.keys())}.")

        agg_fn = agg_map[agg_func]

        preserve_cols = [
            col for col in df.columns
            if col not in key_columns + value_columns + [pivot_column]
        ]

        # If only one value column, we can use direct pivot
        if len(value_columns) == 1:
            pivoted = df.groupBy(*key_columns).pivot(pivot_column).agg(agg_fn(value_columns[0]))

            if preserve_cols:
                preserved = df.groupBy(*key_columns).agg(
                    *[agg_fn(c).alias(c) for c in preserve_cols]
                )
                return preserved.join(pivoted, on=key_columns, how="left")

            return pivoted

        # For multiple value columns: pivot each one and join
        base_df = df.select(*key_columns).distinct()

        if preserve_cols:
            preserved = df.groupBy(*key_columns).agg(
                *[agg_fn(c).alias(c) for c in preserve_cols]
            )
            base_df = base_df.join(preserved, on=key_columns, how="left")

        for val_col in value_columns:
            pivoted = df.groupBy(*key_columns).pivot(pivot_column).agg(agg_fn(val_col))

            # Rename columns to include value_col prefix
            renamed = [
                F.col(c).alias(f"{val_col}_{c}") if c not in key_columns else F.col(c)
                for c in pivoted.columns
            ]
            pivoted = pivoted.select(*renamed)

            base_df = base_df.join(pivoted, on=key_columns, how="left")

        return base_df


