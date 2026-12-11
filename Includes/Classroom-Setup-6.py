# Databricks notebook source
# MAGIC %run ./Classroom-Setup-Common

# COMMAND ----------

# Write your custom Python/PySpark code here

# COMMAND ----------

# ┌──────────────────────────────┐
# | Catalog Variables Definition |
# └──────────────────────────────┘
finance_catalog = DA.finance_catalog

# COMMAND ----------

# ┌──────────────────────────────────────────────────┐
# | Create a one-row temp view with the catalog name |
# └──────────────────────────────────────────────────┘
spark.createDataFrame([(finance_catalog,)], ["finance_catalog"]).createOrReplaceTempView("catalog_vars")

# COMMAND ----------

# - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Write your custom DBSQL code here

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ┌────────────────────────────────────┐
# MAGIC -- | Create a SQL MAP variable named DA |
# MAGIC -- └────────────────────────────────────┘
# MAGIC
# MAGIC -- Declare the SQL MAP variable
# MAGIC DECLARE OR REPLACE DA MAP<STRING,STRING>;
# MAGIC
# MAGIC -- Initialize DA from the existing catalog_vars temp view
# MAGIC SET VAR DA = (
# MAGIC   SELECT map('finance_catalog', finance_catalog)
# MAGIC   FROM catalog_vars
# MAGIC );
# MAGIC
# MAGIC -- Optional: drop the helper temp view now that DA is set
# MAGIC DROP VIEW IF EXISTS catalog_vars;

# COMMAND ----------

# ┌─────────────────────────────────────────────────────────────────────┐
# | Clean-slate guarantee for the 6L Capstone Lab.                      |
# | The lab teaches the learner to build db_finance_{user}.payroll from |
# | scratch — so any artifacts from a previous attempt are dropped now. |
# | Explicit exists-check + log line mirror the [Setup-N] style used by |
# | Setup-3/4/5 destroy task handlers.                                  |
# └─────────────────────────────────────────────────────────────────────┘
catalog_exists = spark.sql(f"SHOW CATALOGS LIKE '{finance_catalog}'").count() > 0
if catalog_exists:
    spark.sql(f"DROP CATALOG IF EXISTS {finance_catalog} CASCADE")
    print(f"[Setup-6] ✓ Previous '{finance_catalog}' catalog dropped — ready for student to build from scratch")
else:
    print(f"[Setup-6] ✓ No prior '{finance_catalog}' catalog found — ready for student to build from scratch")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -

