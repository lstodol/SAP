# Databricks notebook source
# DBTITLE 1,Capture Runtime Mode
dbutils.widgets.dropdown("export_mode", "daily", ["daily", "init", "selected_date"], "1. Export Mode")
dbutils.widgets.text("export_date", "", "2. Export Date") # format: yyyy-MM-dd

# COMMAND ----------

# DBTITLE 1,Import Libraries and Define Dates
from datetime import datetime, timedelta

# Get widget values
export_mode = dbutils.widgets.get("export_mode")
export_date = dbutils.widgets.get("export_date")

# Precompute dates correctly
today = datetime.now().strftime("%Y-%m-%d")
yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
two_years_ago = (datetime.now() - timedelta(days=730)).strftime("%Y-%m-%d")

filter_date = None
date_filter = None

if export_mode == "daily":
    date_filter = f"touchdate = '{yesterday}'"

elif export_mode == "init":
    date_filter = f"touchdate BETWEEN '{two_years_ago}' AND '{yesterday}'"

elif export_mode == "selected_date":
    if not export_date:
        raise ValueError("You selected 'selected_date' mode but 'export_date' is empty.")
    try:
        parsed = datetime.strptime(export_date, "%Y-%m-%d")
        filter_date = parsed.strftime("%Y-%m-%d")
        date_filter = f"touchdate = '{filter_date}'"
    except ValueError:
        raise ValueError(f"Invalid date format for 'export_date': '{export_date}'. Expected yyyy-MM-dd.")

print("SQL WHERE clause:", date_filter)

# COMMAND ----------

# DBTITLE 1,Set AWS S3 Access Parameters
def authenticate_with_s3():
    """
    dbx_secret_scope    : name of the Databricks secret scope with AWS creds
    s3_access_key       : secret key in that scope for AWS_ACCESS_KEY_ID
    s3_secret_key       : secret key in that scope for AWS_SECRET_ACCESS_KEY
    """
    dbx_secret_scope = "TEST_DGBD_SCOPE"

    s3_access_key = dbutils.secrets.get(scope=dbx_secret_scope, key="INTERNAL_S3_ACCESS_KEY")
    s3_secret_key = dbutils.secrets.get(scope=dbx_secret_scope, key="INTERNAL_S3_SECRET_KEY")
    s3_region = dbutils.secrets.get(scope=dbx_secret_scope, key="INTERNAL_S3_REGION")

    spark.conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    spark.conf.set("fs.s3a.access.key", s3_access_key)
    spark.conf.set("fs.s3a.secret.key", s3_secret_key)
    spark.conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    spark.conf.set("fs.s3a.endpoint.region", s3_region)
    spark.conf.set("fs.s3a.endpoint", "s3.amazonaws.com")

# COMMAND ----------

# DBTITLE 1,Create Asset Metadata Helper View
spark.sql(
    """
CREATE OR REPLACE TEMPORARY VIEW asset_metadata AS
SELECT
  assets_sapComId AS asset_sap_id,
  assets_sapComUrl AS asset_url,
  assets_mimeType AS asset_mime_type,
  assets_assetTitle AS asset_name
FROM dgbd.bronze_dam_flat
WHERE assets_sapComId IS NOT NULL AND assets_sapComId <> '';
"""
)

# COMMAND ----------

# DBTITLE 1,Create Base AA Helper View
spark.sql(
    f"""
CREATE OR REPLACE TEMPORARY VIEW base_aa AS
SELECT
  aa.post_evar1,
  aa.post_evar75,
  aa.post_evar21,
  aa.post_evar6,
  aa.post_evar9,
  aa.post_evar10,
  aa.post_evar98,
  aa.post_evar99,
  aa.post_evar103,
  aa.post_evar104,
  aa.post_evar106,
  aa.post_evar109,
  aa.post_evar120,
  aa.post_evar126,
  aa.post_evar128,
  aa.post_evar132,
  aa.post_evar134,
  aa.post_evar20,
  aa.post_evar2,
  aa.post_evar3,
  aa.post_evar46,
  aa.post_evar50,
  aa.post_evar70,
  aa.post_evar92,
  aa.post_evar93,
  aa.post_evar7,
  aa.post_evar76,
  aa.post_evar96,
  aa.post_pagename,
  aa.post_page_url,
  aa.post_tnt_action,
  aa.post_visid_high,
  aa.post_visid_low,
  aa.ref_domain,
  aa.va_closer_id,
  aa.va_closer_detail,
  aa.visit_num,
  aa.visit_page_num,
  aa.browser,
  aa.browser_type,
  aa.first_hit_page_url,
  aa.geo_city,
  aa.geo_country,
  aa.geo_region,
  aa.geo_zip,
  aa.user_agent,
  aa.hit_time_gmt,
  aa.language,
  aa.mc_audiences,
  aa.mcvisid,
  aa.mobile_id,
  aa.os,
  aa.username,
  am.asset_sap_id,
  am.asset_url,
  am.asset_mime_type,
  am.asset_name,
  mailref.email AS smc_email_address,
  CONCAT(post_visid_high, '-', post_visid_low, '-', visit_num) AS temp_interaction_id,
  CONCAT(post_visid_high, '-', post_visid_low, '-', visit_num, '-', visit_page_num, '-', date_format(hit_time_gmt, 'yyyyMMddHHmmss')) AS duration_id,
  CASE 
    WHEN post_event_list RLIKE '(^|,)208(:|=|,|$)' THEN '208'
    WHEN post_event_list RLIKE '(^|,)298(:|=|,|$)' THEN '298'
    ELSE NULL
  END AS event_type,
  CASE
    WHEN UPPER(SPLIT_PART(va_closer_detail, ':', 1)) LIKE 'CRM-%' THEN UPPER(SPLIT_PART(va_closer_detail, ':', 1))
    WHEN post_evar75 LIKE '%campaigncode=%' THEN UPPER(REGEXP_EXTRACT(post_evar75, 'campaigncode=([^&]+)'))
    ELSE ''
  END AS crm_campaign_id
FROM dgbd.bronze_adobe_analytics aa
LEFT JOIN asset_metadata am ON COALESCE(aa.post_evar21, aa.post_evar50) = 'sap:'||am.asset_sap_id
LEFT JOIN dgbd.bronze_lookup_smc_interactions mailref ON COALESCE(aa.post_evar93, aa.post_evar50) = mailref.INTERACTIONSOURCEOBJECT
--WHERE
--  {date_filter}
--  AND (post_event_list RLIKE '(^|,)208(:|=|,|$)' OR post_event_list RLIKE '(^|,)298(:|=|,|$)');
"""
)

spark.catalog.cacheTable("base_aa")

# COMMAND ----------

# DBTITLE 1,Create Session Duration Helper View
spark.sql(
    """
CREATE OR REPLACE TEMPORARY VIEW session_durations AS
SELECT
  temp_interaction_id,
  ROUND((UNIX_TIMESTAMP(MAX(hit_time_gmt)) - UNIX_TIMESTAMP(MIN(hit_time_gmt))) / 60, 0) AS session_duration_min,
  MIN(hit_time_gmt) AS min_hit_time_gmt
FROM base_aa
GROUP BY temp_interaction_id;
"""
)

# COMMAND ----------

# MAGIC %sql
# MAGIC --CREATE OR REPLACE TEMPORARY VIEW page_view_durations AS
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC
# MAGIC SELECT
# MAGIC   duration_id,
# MAGIC   LEAD(hit_time_gmt) OVER (
# MAGIC       PARTITION BY post_visid_high, post_visid_low, visit_num
# MAGIC       ORDER BY visit_page_num
# MAGIC     ) AS next_hit_time,
# MAGIC     next_hit_time,
# MAGIC     hit_time_gmt,
# MAGIC     post_visid_high,
# MAGIC     post_visid_low,
# MAGIC     visit_num,
# MAGIC     visit_page_num,
# MAGIC   UNIX_TIMESTAMP(next_hit_time) - UNIX_TIMESTAMP(hit_time_gmt) AS time_spent_on_page_sec
# MAGIC FROM
# MAGIC   base_aa
# MAGIC ) WHERE time_spent_on_page_sec < 0
# MAGIC

# COMMAND ----------

# DBTITLE 1,Create Planning View
spark.sql(
    """
CREATE OR REPLACE TEMPORARY VIEW planning_view AS
SELECT
  ALLOCADIA_ID AS campaign_planning_crm_campaign,
  CUSTOMER_JOURNEY AS campaign_planning_customer_journey_stage,
  ACTIVITY_TYPE AS campaign_planning_activity_type,
  ACTIVITY_SUBTYPE AS campaign_planning_activity_subtype,
  SOLUTION_AREA AS campaign_planning_solution_area,
  SUB_SOLUTION AS campaign_planning_subsolution_area,
  ROW_NUMBER() OVER (PARTITION BY ALLOCADIA_ID, YEAR ORDER BY CREATE_DATE DESC) AS lfd
FROM dgbd.bronze_mktplanningtool_c4s
WHERE UPPER(ITEM_TYPE) = 'LINE_ITEM' AND UPPER(ALLOCADIA_ID) LIKE 'CRM-%';
"""
)

spark.catalog.cacheTable("planning_view")

# COMMAND ----------

# DBTITLE 1,Create Contact Ref ID's Helper View
spark.sql(
    """
CREATE OR REPLACE TEMPORARY VIEW ref_ids AS
SELECT ref_mcvisid, ref_ids_id
FROM (
  SELECT
    mcvisid AS ref_mcvisid,
    smc.InteractionContactId AS ref_ids_id,
    ROW_NUMBER() OVER (PARTITION BY mcvisid ORDER BY smc.interactiontimestamputc DESC) AS lfd
  FROM base_aa aa
  INNER JOIN dgbd.bronze_lookup_smc_interactions smc
    ON aa.post_evar93 = smc.InteractionSourceObject
    AND smc.InteractionContactOrigin='YY_SAPCOM_IDS'
  WHERE aa.post_evar93 <> '' AND mcvisid <> ''
)
WHERE lfd = 1;
"""
)

spark.catalog.cacheTable("ref_ids")

# COMMAND ----------

# DBTITLE 1,Create BDM_View Base
spark.sql(
    """
CREATE OR REPLACE TEMPORARY VIEW bdm_view_base AS
SELECT
  aa.*,
  vm.va_description AS channel_name,
  mda.`Device Type` AS device_type,
  plan.campaign_planning_customer_journey_stage,
  plan.campaign_planning_activity_type,
  plan.campaign_planning_activity_subtype,
  plan.campaign_planning_solution_area,
  plan.campaign_planning_subsolution_area,
  sdur.session_duration_mins,
  pvdur.page_view_duration_sec,
  sdur.min_hit_time_gmt,
  ref.ref_ids_id
FROM base_aa aa
LEFT JOIN dgbd.bronze_lookup_va_details vm ON aa.va_closer_id = vm.ref_va_id
LEFT JOIN dgbd.bronze_lookup_mobile_device_attributes mda ON aa.mobile_id = mda.mobile_id
LEFT JOIN (
  SELECT * FROM planning_view WHERE lfd = 1
) plan ON plan.campaign_planning_crm_campaign = aa.crm_campaign_id
LEFT JOIN session_durations sdur ON sdur.temp_interaction_id = aa.temp_interaction_id
LEFT JOIN page_view_durations pvdur ON pvdur.duration_id = aa.duration_id
LEFT JOIN ref_ids ref ON ref.ref_mcvisid = aa.mcvisid;
"""
)

# COMMAND ----------

# DBTITLE 1,Create Final Output
spark.sql(
    """
CREATE OR REPLACE TEMPORARY VIEW bdm_view AS
SELECT
  CONCAT('AA-', event_type, '-', temp_interaction_id, '-', visit_page_num, '-', date_format(hit_time_gmt, 'yyyyMMddHHmmss')) AS interaction_id,
  to_date(hit_time_gmt) AS interaction_date,
  hit_time_gmt AS interaction_ts,
  CASE
    WHEN post_pagename <> '' OR post_page_url <> '' THEN 'page view'
    WHEN event_type IN ('208', '298') THEN 'download'
    ELSE ''
  END AS interaction_type,
  CASE
    WHEN post_pagename <> '' OR post_page_url <> '' THEN 'page view'
    WHEN event_type = '208' THEN 'asset download'
    WHEN event_type = '298' THEN 'asset download attempt'
    ELSE ''
  END AS interaction_name,

  ---------------- SOURCE INFORMATION ---------------------------------------
  'adobe analytics' AS source_platform,
  'aa' AS source_code,
  'web' AS source_property_type,
  'internal' AS source_origin_type,
  'web' AS source_medium,

  ---------------- CHANNEL INFORMATION -------------------------------------
  channel_name,
  ref_domain AS channel_source,
  LEFT(va_closer_detail, CHARINDEX(':', va_closer_detail) - 1) AS channel_tactic,

  ---------------- PERFORMANCE TRACKING ID'S ------------------------------
  CASE WHEN LOWER(va_closer_detail) LIKE 'crm%' THEN SPLIT_PART(va_closer_detail, ':', 2) ELSE '' END AS performance_pttid,
  LEFT(va_closer_detail, CHARINDEX(':', va_closer_detail) - 1) AS performance_idp,
  crm_campaign_id AS performance_crm_campaign,
  "MISSING crm_camp.CRM_OBJEC4___T" AS performance_crm_campaign_type,
  "MISSING crm_camp.0CRM_TACTIC___T" AS performance_crm_campaign_subtype,
  "MISSING CAMP_TYPETX" AS performance_crm_campaign_objective,

  ---------------- PLANNING DATA -------------------------------------
  campaign_planning_customer_journey_stage,
  campaign_planning_activity_type,
  campaign_planning_activity_subtype,
  campaign_planning_solution_area,
  campaign_planning_subsolution_area,

  ---------------- ITEM OF INTEREST -------------------------------------
  REPLACE(SPLIT_PART(post_evar98, '|', 1), 'No Item of Interest Value', '') AS item_of_interest1,
  REPLACE(SPLIT_PART(post_evar98, '|', 2), 'No Item of Interest Value', '') AS item_of_interest2,
  REPLACE(SPLIT_PART(post_evar98, '|', 3), 'No Item of Interest Value', '') AS item_of_interest3,
  
  ---------------- GEOLOCATION INFO -------------------------------------
  geo_country AS geolocation_country,
  geo_region AS geolocation_region,
  geo_city AS geolocation_city,
  geo_zip AS geolocation_zipcode,

  ---------------- DEVICE INFO -------------------------------------
  CASE
    WHEN os LIKE 'Windows %' THEN 'Windows'
    WHEN os LIKE 'Linux %' THEN 'Linux'
    WHEN os LIKE 'OS X%' THEN 'OS X'
    WHEN os LIKE 'macOS%' THEN 'macOS'
    WHEN os LIKE 'iOS%' THEN 'iOS'
    WHEN os LIKE 'Android%' THEN 'Android'
    ELSE os
  END AS device_operating_system,
  CASE
    WHEN os LIKE 'Windows %' THEN REPLACE(os, 'Windows ', '')
    WHEN os LIKE 'Linux %' THEN REPLACE(os, 'Linux ', '')
    WHEN os LIKE 'OS X%' THEN REPLACE(os, 'OS X ', '')
    WHEN os LIKE 'macOS%' THEN REPLACE(os, 'macOS ', '')
    WHEN os LIKE 'iOS%' THEN REPLACE(os, 'iOS ', '')
    WHEN os LIKE 'Android%' THEN REPLACE(os, 'Android ', '')
    ELSE ''
  END AS device_operating_system_version,
  language AS device_language,
  browser_type AS device_web_info_browser,
  browser AS device_web_info_browser_version,
  user_agent AS device_user_agent,

  ---------------- PAGE INFO -------------------------------------
  'TBD' AS page_id,
  post_evar128 AS page_title,
  post_evar75 AS page_raw_url,
  SPLIT_PART(post_evar75, '?', 1) AS page_url,
  SPLIT_PART(post_evar75, '?', 2) AS page_query_string,
  post_evar7 AS page_domain,
  post_evar76 AS page_referrer,
  post_evar20 AS page_name,
  post_evar20 AS page_detail,
  post_evar3 AS page_section,
  post_evar70 AS page_template,
  SPLIT_PART(post_evar96, '^', 1) AS page_breadcrumb1,
  SPLIT_PART(post_evar96, '^', 2) AS page_breadcrumb2,
  SPLIT_PART(post_evar96, '^', 3) AS page_breadcrumb3,
  SPLIT_PART(post_evar96, '^', 4) AS page_breadcrumb4,
  SPLIT_PART(post_evar96, '^', 5) AS page_breadcrumb5,
  SPLIT_PART(post_evar96, '^', 6) AS page_breadcrumb6,
  SPLIT_PART(post_evar96, '^', 7) AS page_breadcrumb7,
  SPLIT_PART(post_evar96, '^', 8) AS page_breadcrumb8,
  SPLIT_PART(post_evar96, '^', 9) AS page_breadcrumb9,
  SPLIT_PART(post_evar96, '^', 10) AS page_breadcrumb10,
  post_evar2 AS page_language,
  SPLIT_PART(post_evar1, ':', -1) AS page_country,
  post_evar46 AS page_access_level,
  post_evar132 AS page_publish_date,
  post_evar134 AS page_modify_date,
  page_view_duration_sec AS time_spent_on_page_sec,

  ---------------- SESSION DETAILS -------------------------------------
  interaction_id AS session_id,
  min_hit_time_gmt AS session_ts,
  session_duration_min,
  first_hit_page_url AS session_landing_page,
  CASE
    WHEN post_evar9 = 'logY' THEN 'yes'
    WHEN post_evar9 = 'logN' THEN 'no'
    ELSE 'not determined'
  END AS session_login_status,
  post_evar10 AS session_login_id,

  --------------- AUDIENCE & EXPERIMENT INFO ------------------------
  CASE WHEN mc_audiences <> '' THEN 'aam' END AS audience1_source,
  CASE WHEN mc_audiences <> '' THEN SPLIT_PART(mc_audiences, ',', 1) END AS audience1_id,
  post_tnt_action AS experience_name,

  ---------------- USER DETAILS -------------------------------------
  REGEXP_SUBSTR(post_evar6, '(?<=0:)[^|]+') AS user_role,
  REPLACE(REGEXP_SUBSTR(post_evar6, '(?<=1:)[^|]+'), 'UID/IDS Data Not Available', '') AS user_relationship,
  REPLACE(REGEXP_SUBSTR(post_evar6, '(?<=2:)[^|]+'), 'UID/IDS Data Not Available', '') AS user_industry,
  REPLACE(REGEXP_SUBSTR(post_evar6, '(?<=3:)[^|]+'), 'UID/IDS Data Not Available', '') AS user_department,
  REPLACE(REGEXP_SUBSTR(post_evar6, '(?<=4:).*'), 'UID/IDS Data Not Available', '') AS user_job_function,

  ------------------ IDENTITY INFO -------------------------------------
  mcvisid AS identity_ecid,
  ref_ids_id AS identity_uuid,
  post_evar126 AS identity_aam_uuid,
  post_evar92 AS identity_mcid,
  post_evar120 AS identity_marketo_id,
  username AS identity_login,
  post_evar75 AS identity_lead_id,

  ---------------- ASSET METADATA -------------------------------------
  REGEXP_SUBSTR(post_evar21, '(?<=sap:)[0-9a-fA-F-]{36}') AS asset_aem_id,
  asset_sap_id,
  asset_url,
  asset_mime_type,
  asset_name,
  REGEXP_SUBSTR(post_evar21, '(?<=sap:)[0-9a-fA-F-]{36}') AS asset_software_download_id,
  post_evar99 AS asset_digital_library_id,
  CASE
    WHEN LOWER(post_evar109) LIKE 'asset:crm%' THEN REGEXP_SUBSTR(post_evar109, '(?<=asset:)[^|]+')
    ELSE NULL
  END AS asset_crm_code,
  post_evar103 AS asset_restriction_type,
  post_evar104 AS asset_restriction_popup_count,
  post_evar106 AS asset_restriction_token_count,

  ----------------- CONTROL DATA -----------------------------------
  '1st party' AS control_data_type,
  'batch' AS control_ingestion_method,
  'adobe analytics' AS control_contact_origin,

  ----------------- E-MAIL --------------------------------------
  smc_email_address
FROM bdm_view_base;
"""
)

# COMMAND ----------

# DBTITLE 1,Execute Export Logic
# authenticate_with_s3()

s3_path = "s3a://hcp-c914288d-2e78-4acf-8410-07f2777311bd/Data_Lake/"
adls_path = "abfss://dgbd@coredatalaketestint.dfs.core.windows.net/store/rawdata/bdm_view_test"
source_view = "bdm_view"

if export_mode == "init":
    write_mode = "overwrite"
    print(f"[INFO] Running full export from {two_years_ago} to {yesterday}")
else:
    write_mode = "append"
    print(f"[INFO] Running export for selected date: {filter_date}")

# df.write   .mode(write_mode) \
#   .option("compression", "gzip") \
#   .option("header", True) \
#   .partitionBy("interaction_date") \
#   .csv(s3_path)

df = spark.sql(
    """
        SELECT * FROM bdm_view
    """
)

df.write.mode(write_mode).saveAsTable("dgbd.bdm_view_init")

# COMMAND ----------

adls_path = (
    "abfss://dgbd@coredatalaketestint.dfs.core.windows.net/store/rawdata/bdm_view_test"
)

df = spark.sql(
    """
        SELECT * FROM dgbd.bdm_view_init
    """
)

df.write.mode("overwrite").option("compression", "gzip").option("header", True).csv(
    adls_path
)
