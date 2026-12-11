# Databricks notebook source
# MAGIC %md
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img
# MAGIC     src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png"
# MAGIC     alt="Databricks Learning"
# MAGIC   >
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Get Started with Data Governance on Databricks
# MAGIC
# MAGIC In this course, you will explore Unity Catalog and fine-grained access controls on Databricks with hands-on demos and a capstone lab. You will learn about table types, catalog and schema configuration, group-based access management, and access control migration strategies. The course includes demos on applying Fine-Grained Access Controls with Row Level Security and Column Masking, Attribute based access control, combining controls, migrating controls, and a lab for comprehensive governance implementation.
# MAGIC
# MAGIC <br/>
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Prerequisites
# MAGIC
# MAGIC This content is designed for participants who possess the following skills and experience:
# MAGIC
# MAGIC - **Platform Proficiency**
# MAGIC   - Familiarity with the Databricks workspace environment, including working with notebooks (`SQL`, `Python`, or `Markdown`).
# MAGIC
# MAGIC   - Basic understanding of cloud computing concepts such as virtual machines and object storage.
# MAGIC
# MAGIC   - Awareness of key Databricks components, such as Unity Catalog and Delta Lake, is helpful but not mandatory.
# MAGIC
# MAGIC - **Applied Experience**
# MAGIC   - Intermediate experience with SQL for querying, filtering, sorting, and analyzing datasets.
# MAGIC
# MAGIC   - Basic familiarity with Python programming and Jupyter notebook usage.
# MAGIC
# MAGIC   - Prior practice with relational databases and basic data manipulation tasks.
# MAGIC
# MAGIC - **Domain Knowledge**
# MAGIC   - Basic knowledge of data warehousing concepts and the role of ETL processes.
# MAGIC
# MAGIC   - An introductory awareness of data governance, compliance, or security principles is beneficial.
# MAGIC
# MAGIC <br/>
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Course Agenda
# MAGIC
# MAGIC The following modules are part of the **Get Started with Data Governance on Databricks** course by **Databricks Academy**.
# MAGIC
# MAGIC | Module | Content |
# MAGIC |:----:|-------|
# MAGIC | **Module 1 - Databricks Overview** | **Lecture -** Databricks Data Intelligence Platform<br/>**Demo -** Databricks Workspace Walkthrough |
# MAGIC | **[Module 2 - Core Concepts and Architecture]($./M02 - Core Concepts and Architecture)** | [**Lecture -** Unity Catalog Fundamentals]($./M02 - Core Concepts and Architecture/2.1 Lecture - Unity Catalog Fundamentals)<br/>[**Lecture -** Centralized Governance and Visibility in Unity Catalog]($./M02 - Core Concepts and Architecture/2.2 Lecture - Centralized Governance and Visibility in Unity Catalog) |
# MAGIC | **[Module 3 - Unity Catalog Permission Model]($./M03 - Unity Catalog Permission Model)** | [**Lecture -** Privileges in Unity Catalog]($./M03 - Unity Catalog Permission Model/3.1 Lecture - Privileges in Unity Catalog)<br/>[**Lecture -** Databricks Roles]($./M03 - Unity Catalog Permission Model/3.2 Lecture - Databricks Roles) |
# MAGIC | **[Module 4 - Navigate and Access Data Catalogs]($./M04 - Navigate and Access Data Catalogs)** | [**Demo -** Exploring Unity Catalog and Governed Assets]($./M04 - Navigate and Access Data Catalogs/4.1 Demo - Exploring Unity Catalog and Governed Assets) <br/>|
# MAGIC | **[Module 5 - Search, Tagging, and Data Lineage]($./M05 - Search Tagging and Data Lineage)** | [**Demo -** Governed Tagging, Discovery, and Lineage in Unity Catalog]($./M05 - Search Tagging and Data Lineage/5.1 Demo - Governed Tagging, Discovery, and Lineage in Unity Catalog) |
# MAGIC | **[Module 6 - Fine-Grained Access Control]($./M06 - Fine-Grained Access Control)** | [**Lecture -** Unity Catalog Privilege Model and Governance Approaches]($./M06 - Fine-Grained Access Control/6.1 Lecture - Unity Catalog Privilege Model and Governance Approaches)<br/>[**Demo -** Implementing Fine-Grained Access Controls]($./M06 - Fine-Grained Access Control/6.2 Demo - Implementing Fine-Grained Access Controls) |
# MAGIC | **Final Course Lab** | [**Lab -** Unified Data Governance on Databricks]($./7L - Unified Data Governance on Databricks) |
# MAGIC
# MAGIC <br/>
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Requirements
# MAGIC
# MAGIC Please review the following requirements before starting the lesson:
# MAGIC
# MAGIC * To run demo and lab notebooks, use **Serverless compute**, which Databricks Free Edition enables by default.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC &copy; 2026 Databricks, Inc. All rights reserved. Apache, Apache Spark, Spark, the Spark Logo, Apache Iceberg, Iceberg, and the Apache Iceberg logo are trademarks of the <a href="https://www.apache.org/" target="_blank">Apache Software Foundation</a>.<br/><br/><a href="https://databricks.com/privacy-policy" target="_blank">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use" target="_blank">Terms of Use</a> | <a href="https://help.databricks.com/" target="_blank">Support</a>
