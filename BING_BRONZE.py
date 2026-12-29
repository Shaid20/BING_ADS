# Databricks notebook source
# MAGIC %md
# MAGIC ##BRONZE LAYER##

# COMMAND ----------

# MAGIC %md
# MAGIC ##Creating Catalog and Medallion Schemas##

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS BING;
# MAGIC
# MAGIC -- 2. Create the Schemas/Databases inside that catalog
# MAGIC CREATE SCHEMA IF NOT EXISTS BING.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS BING.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS BING.gold;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##Importing  Data from source volume path##

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *

source_path = "/Volumes/workspace/default/adb_batch/BING_MultiDays.csv"

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("mode", "PERMISSIVE")
    .csv(source_path)
)

# display(df)

# COMMAND ----------

# display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Renaming Column Name##

# COMMAND ----------

DF1 = (
    df
    .withColumnRenamed("Account number", "Account_number")
    .withColumnRenamed("Account name", "Account_name")
    .withColumnRenamed("Top vs. other", "Top_vs_other")
    .withColumnRenamed("Final URL", "Final_URL")
    .withColumnRenamed("Account status", "Account_status")
    .withColumnRenamed("Device type", "Device_type")
    .withColumnRenamed("Campaign status", "Campaign_status")
    .withColumnRenamed("Campaign name", "Campaign_name")
    .withColumnRenamed("Ad group", "Ad_group")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Selecting Columns##

# COMMAND ----------

df2 = DF1.select(
        "Account_number",
        "Account_name",
        "Top_vs_other",
        "Final_URL",
        "Account_status",
        "Device_type",
        "Campaign_status",
        "Campaign_name",
        "Ad_group"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ##Stampning ETL Timestamps##

# COMMAND ----------

bronze_df = (
    df2
    .withColumn("ingestion_timestamp", F.current_timestamp())    
)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Loading Data in Bronze layer as delta ##

# COMMAND ----------

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("BING.bronze.ADS")
)

# COMMAND ----------



# COMMAND ----------

