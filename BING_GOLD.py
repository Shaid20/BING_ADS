# Databricks notebook source
# MAGIC %md
# MAGIC ##Gold layer##

# COMMAND ----------

# MAGIC %md
# MAGIC ##Creating View for MVP ##

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE VIEW BING.gold.vw_bing_ads_summary AS
SELECT
    f.account_key,
    a.Account_number,
    a.Account_name,

    f.campaign_key,
    c.Campaign_name,

    f.ad_group_key,
    g.Ad_group

FROM BING.silver.fact_bing_ads f

LEFT JOIN BING.silver.dim_account a
    ON f.account_key = a.account_key

LEFT JOIN BING.silver.dim_campaign c
    ON f.campaign_key = c.campaign_key

LEFT JOIN BING.silver.dim_ad_group g
    ON f.ad_group_key = g.ad_group_key
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC Select *  from BING.gold.vw_bing_ads_summary 

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW BING.gold.vw_account_campaign_summary AS
# MAGIC
# MAGIC SELECT
# MAGIC     account_key,
# MAGIC     Account_number,
# MAGIC     Account_name,
# MAGIC     COUNT(DISTINCT campaign_key) AS total_campaigns,
# MAGIC     COUNT(DISTINCT ad_group_key) AS total_ad_groups
# MAGIC
# MAGIC FROM BING.gold.vw_bing_ads_summary
# MAGIC
# MAGIC GROUP BY
# MAGIC     account_key,
# MAGIC     Account_number,
# MAGIC     Account_name;

# COMMAND ----------

# MAGIC %md
# MAGIC ##Campaign Count by Each Account##

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from BING.gold.vw_account_campaign_summary 

# COMMAND ----------

# MAGIC %md
# MAGIC ##Ad groups by Each Campaign##

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW BING.gold.vw_campaign_adgroup_summary AS
# MAGIC
# MAGIC SELECT
# MAGIC     account_key,
# MAGIC     Account_name,
# MAGIC     campaign_key,
# MAGIC     Campaign_name,
# MAGIC     COUNT(DISTINCT ad_group_key) AS total_ad_groups
# MAGIC
# MAGIC FROM BING.gold.vw_bing_ads_summary
# MAGIC
# MAGIC GROUP BY
# MAGIC     account_key,
# MAGIC     Account_name,
# MAGIC     campaign_key,
# MAGIC     Campaign_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from BING.gold.vw_campaign_adgroup_summary