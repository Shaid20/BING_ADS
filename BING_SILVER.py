# Databricks notebook source
# MAGIC %md
# MAGIC ##Silver layer##

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *


df_silver = spark.table("BING.bronze.ADS")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Imported bronze data and cleaning##

# COMMAND ----------

from pyspark.sql import functions as F

# Step 1: Identify string columns
string_columns = df_silver.columns

# Step 2: Remove leading and trailing spaces
for column in string_columns:
    df_silver = df_silver.withColumn(
        column,
        F.trim(F.col(column))
    )

# Step 3: Replace empty strings with NULL
for column in string_columns:
    df_silver = df_silver.withColumn(
        column,
        F.when(F.col(column) == "", None)
         .otherwise(F.col(column))
    )

# Step 4: Drop records with missing mandatory fields
df_silver = df_silver.dropna(
    subset=[
        "Account_number",
        "Account_name",
        "Campaign_name"
    ]
)

# Step 5: Remove duplicate records
df_silver = df_silver.dropDuplicates()

# Step 6: Standardize categorical columns
df_silver = (
    df_silver
    .withColumn("Account_status", F.upper(F.col("Account_status")))
    .withColumn("Campaign_status", F.upper(F.col("Campaign_status")))
    .withColumn("Device_type", F.initcap(F.col("Device_type")))
    .withColumn("Top_vs_other", F.initcap(F.col("Top_vs_other")))
)

# Step 7: Save Silver Delta table
(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    #.option("overwriteSchema", "true")
    .saveAsTable("BING.silver.BNG_ads_clean")
)

# Step 8: Display cleaned data
# display(df_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Creating Dimensions for Account table##

# COMMAND ----------

dim_account = (
    df_silver
    .select(
        "Account_number",
        "Account_name",
        "Account_status"
    )
    .dropDuplicates(["Account_number"])
    .withColumn(
        "account_key",
        F.xxhash64("Account_number")
    )
)

dim_account.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("BING.silver.dim_account")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Creating Dimension for Campaign table##

# COMMAND ----------

dim_campaign = (
    df_silver
    .select(
        "Campaign_name",
        "Campaign_status"
    )
    .dropDuplicates(["Campaign_name"])
    .withColumn(
        "campaign_key",
        F.xxhash64("Campaign_name")
    )
)

dim_campaign.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("BING.silver.dim_campaign")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Creating Dimension for AD Group table##

# COMMAND ----------

dim_ad_group = (
    df_silver
    .select(
        "Campaign_name",
        "Ad_group"
    )
    .dropDuplicates()
    .withColumn(
        "ad_group_key",
        F.xxhash64("Campaign_name", "Ad_group")
    )
)

dim_ad_group.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("BING.silver.dim_ad_group")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Creating Dimension for device table##

# COMMAND ----------

dim_device = (
    df_silver
    .select("Device_type")
    .distinct()
    .withColumn(
        "device_key",
        F.xxhash64("Device_type")
    )
)

dim_device.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("BING.silver.dim_device")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Creating Dimension for Fact table##

# COMMAND ----------

from pyspark.sql import functions as F

fact_df = (
    df_silver
    .join(
        dim_account.select("Account_number", "account_key"),
        "Account_number",
        "left"
    )
    .join(
        dim_campaign.select("Campaign_name", "campaign_key"),
        "Campaign_name",
        "left"
    )
    .join(
        dim_ad_group.select(
            "Campaign_name", "Ad_group", "ad_group_key"
        ),
        ["Campaign_name", "Ad_group"],
        "left"
    )
    .select(
        "account_key",
        "campaign_key",
        "ad_group_key"
    )
    .dropDuplicates()
)

# COMMAND ----------

fact_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ##Loading it as fact_bing_ads table ##

# COMMAND ----------

fact_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("BING.silver.fact_bing_ads")

# COMMAND ----------

