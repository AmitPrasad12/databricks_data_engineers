# Databricks notebook source
# MAGIC %md
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img
# MAGIC     src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png"
# MAGIC     alt="Databricks Learning"
# MAGIC   >
# MAGIC </div>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <div style="display: flex; justify-content: space-between; align-items: center; padding: 8px 16px; background: #F8F9FA; border-bottom: 2px solid #E0E0E0; margin: 0; line-height: 1;">
# MAGIC     <div style="font-size: 14px; color: #666;">
# MAGIC         <span style="font-weight: bold; color: #333;">Get Started with Data Governance on Databricks</span>
# MAGIC         <span style="margin-left: 8px; color: #999;">|</span>
# MAGIC         <span style="margin-left: 8px;">Final Course Lab</span>
# MAGIC     </div>
# MAGIC     <div style="display: flex; align-items: center; gap: 8px;">
# MAGIC         <img src="https://cdn.simpleicons.org/databricks/FF3621" width="24" height="24"/>
# MAGIC     </div>
# MAGIC </div>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC # Lab - Unified Data Governance on Databricks
# MAGIC
# MAGIC ## Overview
# MAGIC In this lab, we will explore Unity Catalog's security features for robust data governance in Databricks. Through practical tasks, you will build and tag catalogs, schemas, tables, and secure views, and define user-defined functions for masking and filtering. You'll perform permission management actions and observe the effects on data access for different users, using helper tools to validate results. By completing the lab, you'll be able to safeguard sensitive data and uphold compliance within a collaborative workspace.
# MAGIC
# MAGIC
# MAGIC
# MAGIC <div style="border-left: 4px solid #ffc107; background: #fffde7; padding: 16px 20px; border-radius: 4px; margin: 16px 0;">
# MAGIC   <div style="display: flex; align-items: flex-start; gap: 12px;">
# MAGIC     <span style="font-size: 24px;">🎯</span>
# MAGIC     <div>
# MAGIC       <strong style="color: #ff8f00; font-size: 1.1em;">Learning Objectives</strong>
# MAGIC       <p style="margin: 8px 0 0 0; color: #333;">By the end of this lab, you will be able to:</p>
# MAGIC       <ul style="margin: 8px 0 0 20px; color: #333;">
# MAGIC         <li>Apply user-defined functions to implement column masking and row-level security on sensitive payroll data</li>
# MAGIC         <li>Demonstrate the creation, tagging, and population of catalogs, schemas, and related tables within Unity Catalog</li>
# MAGIC         <li>Execute permission grants and revocations to manage access for primary and secondary principals</li>
# MAGIC         <li>Perform queries and analyze data object access using secure views and helper functions</li>
# MAGIC       </ul>
# MAGIC     </div>
# MAGIC   </div>
# MAGIC </div>
# MAGIC
# MAGIC
# MAGIC <div style="border-left: 4px solid #2196f3; background: #e3f2fd; padding: 16px 20px; border-radius: 4px; margin: 16px 0;">
# MAGIC   <div style="display: flex; align-items: flex-start; gap: 12px;">
# MAGIC     <span style="font-size: 24px;">📋</span>
# MAGIC     <div>
# MAGIC       <strong style="color: #1565c0; font-size: 1.1em;">Prerequisites</strong>
# MAGIC       <p style="margin: 8px 0 0 0; color: #333;">In order to follow along with this demo, you will need:</p>
# MAGIC       <ul style="margin: 8px 0 0 20px; color: #333;">
# MAGIC         <li>Cloud resources to support the <strong>metastore</strong>.</li>
# MAGIC         <li>Access to a <strong>Unity-Catalog enabled Databricks Workspace</strong> with the ability to create catalogs in your metastore.</li>
# MAGIC       </ul>
# MAGIC     </div>
# MAGIC   </div>
# MAGIC </div>
# MAGIC
# MAGIC <div style="border-left: 4px solid #4caf50; background: #e8f5e9; padding: 16px 20px; border-radius: 4px; margin: 16px 0;">
# MAGIC   <div style="display: flex; align-items: flex-start; gap: 12px;">
# MAGIC     <span style="font-size: 24px;">⚙️</span>
# MAGIC     <div>
# MAGIC       <strong style="color: #2e7d32; font-size: 1.1em;">Requirements</strong>
# MAGIC       <p style="margin: 8px 0 0 0; color: #333;">To run this notebook, you need to meet the following technical considerations:</p>
# MAGIC       <ul style="margin: 8px 0 0 20px; color: #333;">
# MAGIC         <li><strong>Serverless compute (v4 or above)</strong>, which Databricks Free Edition includes.</li>
# MAGIC         <li><strong>Unity Catalog</strong> enabled workspace</li>
# MAGIC         <li><strong>Serverless</strong> compute enabled</li>
# MAGIC         <li><strong>CREATE CATALOG</strong> and <strong>USE CATALOG</strong> privileges in the metastore in order to create and manage catalogs</li>
# MAGIC         <li><strong>CREATE SCHEMA</strong> and <strong>USE SCHEMA</strong> privileges in the metastore in order to create and manage schemas</li>
# MAGIC         <li><strong>CREATE TABLE</strong> privileges on catalog schema(s) to create tables</li>
# MAGIC       </ul>
# MAGIC     </div>
# MAGIC   </div>
# MAGIC </div>
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <div style="max-width: 1200px; margin: 0 auto; font-family: sans-serif;">
# MAGIC <div style="background: #F9F7F4; border-radius: 10px; padding: 22px 26px; box-shadow: 0 2px 8px rgba(27,49,57,0.06); border-top: 6px solid #FF5F46;">
# MAGIC   <div style="font-size: 18pt; font-weight: 700; color: #0b2026; margin-bottom: 12px;">
# MAGIC     Need Help? Use Genie Code
# MAGIC   </div>
# MAGIC   <div style="font-size: 15pt; color: #0b2026; line-height: 1.6; margin-bottom: 16px;">
# MAGIC     Genie is an AI-powered assistant that can help you as you work through this lab.
# MAGIC     Use it if you get stuck or want a little extra guidance.
# MAGIC   </div>
# MAGIC   <div style="display: flex; gap: 10px;">
# MAGIC     <a href="https://docs.databricks.com/aws/en/genie-code/" target="_blank" style="display: inline-block; background: #1B5162; color: white; font-size: 14pt; font-weight: 700; padding: 10px 22px; border-radius: 8px; text-decoration: none;">AWS →</a>
# MAGIC     <a href="https://learn.microsoft.com/en-us/azure/databricks/genie-code/use-genie-code" target="_blank" style="display: inline-block; background: #1B5162; color: white; font-size: 14pt; font-weight: 700; padding: 10px 22px; border-radius: 8px; text-decoration: none;">Azure →</a>
# MAGIC     <a href="https://docs.databricks.com/gcp/en/genie-code/" target="_blank" style="display: inline-block; background: #1B5162; color: white; font-size: 14pt; font-weight: 700; padding: 10px 22px; border-radius: 8px; text-decoration: none;">GCP →</a>
# MAGIC   </div>
# MAGIC </div>
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Classroom Setup
# MAGIC
# MAGIC Run the following cell to configure your working environment for this notebook.
# MAGIC
# MAGIC **NOTE:** The `DA` object is only used in Databricks Academy courses and is not available outside of these courses. It will dynamically reference the information needed to run the course in your environment.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC ### Compute Requirements
# MAGIC
# MAGIC <div style="border-left: 4px solid #f44336; background: #ffebee; padding: 16px 20px; border-radius: 4px; margin: 16px 0;">
# MAGIC   <div style="display: flex; align-items: flex-start; gap: 12px;">
# MAGIC     <span style="font-size: 24px;">🚨</span>
# MAGIC     <div>
# MAGIC       <strong style="color: #c62828; font-size: 1.1em;">REQUIRED – SELECT SERVERLESS COMPUTE</strong>
# MAGIC       <p style="margin: 8px 0 0 0; color: #333;">This notebook runs on <strong>Serverless</strong> compute, which Databricks Free Edition includes. Select it before executing any cells.</p>
# MAGIC       <p style="margin: 8px 0 0 0; color: #333;"><strong>To select your compute resource:</strong></p>
# MAGIC       <ol style="margin: 8px 0 0 20px; padding-left: 20px; color: #333;">
# MAGIC         <li style="margin: 0; padding: 0;">Click the <strong>Connect</strong> drop-down menu at the top-right of the notebook (default: <strong>Serverless</strong>).</li>
# MAGIC         <li style="margin: 0; padding: 0;">Select <strong>Serverless</strong>.</li>
# MAGIC       </ol>
# MAGIC       <p style="margin: 8px 0 0 0; color: #333;"><strong>Testing configuration:</strong> This notebook was tested using Serverless compute <strong>&gt;= v4</strong>. For more details on Serverless versions, see the <a href="https://docs.databricks.com/aws/en/compute/serverless/dependencies" style="color: #c62828; text-decoration: none; font-weight: 500;">Databricks documentation</a>.</p>
# MAGIC     </div>
# MAGIC   </div>
# MAGIC </div>
# MAGIC

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <div style="border-left: 4px solid #1976d2; background: #e3f2fd; padding: 16px 20px; border-radius: 4px; margin: 16px 0;">
# MAGIC     <div style="display: flex; align-items: flex-start; gap: 12px;">
# MAGIC         <span style="font-size: 24px;">ℹ️</span>
# MAGIC         <div>
# MAGIC             <strong style="color: #0d47a1; font-size: 1.1em;">Classroom Setup</strong>
# MAGIC             <p style="margin: 8px 0 0 0; color: #333;">This lab's setup runs in <strong>a few seconds</strong>. It prepares a clean slate by removing any <code>db_finance_{your_username}</code> catalog left over from a previous attempt, so you build the finance catalog and its objects from scratch in the tasks below. Unlike Demos 3–5, there is <strong>no pre-built pipeline</strong> here — you create every object by hand. (This <code>db_finance_*</code> catalog is separate from the <code>db_office_*</code> catalog used in Demos 3–5.)</p>
# MAGIC         </div>
# MAGIC     </div>
# MAGIC </div>

# COMMAND ----------

# MAGIC %run ./Includes/Classroom-Setup-6

# COMMAND ----------

# MAGIC %md
# MAGIC ### Core Functionality:
# MAGIC * **Creates a DA object** provided by the Databricks Academy to refer to major variables required for this notebook.
# MAGIC * Resolves your SQL warehouse, and creates or reuses the course's secondary service principal, `learn_governance_secondary`, that the demo queries run as.
# MAGIC * Creates the governed tags this course assigns (`pii`, `classification`, `geo_access`, `environment`, `cost_center`, and `data_quality`) if they don't exist yet.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Other Conventions:
# MAGIC
# MAGIC Throughout this lab, we'll refer to the object `DA`. This object, provided by Databricks Academy, contains variables such as your username, catalog name, schema name, working directory, and dataset locations. Run the code block below to view these details:

# COMMAND ----------

# List the DA object components
# (Works with both Classic Compute and Serverless Compute)
print(f"Username:                           {DA.username}")
print(f"Default Catalog Name:               {DA.catalog_name}")
print(f"Finance Catalog Name (to create):   {DA.finance_catalog}")
print(f"Warehouse Name:                     {DA.warehouse_name}")
print(f"Warehouse ID:                       {DA.warehouse_id}")
print(f"IAM Secondary Principal Name:       {DA.iam.secondary}")
print(f"IAM Secondary Principal Client ID:  {DA.iam.secondary_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tasks to Perform
# MAGIC
# MAGIC As part of this lab, you are required to perform the following tasks:
# MAGIC
# MAGIC #### Stage 1: Analyzing Group Membership and Security Context
# MAGIC * **Task 1:** Check Workspace Security Group Memberships
# MAGIC
# MAGIC #### Stage 2: Data Objects and Tagging
# MAGIC * **Task 2:** Creating and Tagging Data Governance Objects
# MAGIC   * 2.1 Creating and Tagging the Finance Catalog
# MAGIC   * 2.2 Creating and Tagging the Payroll Schema
# MAGIC   * 2.3 Verifying Current Catalog, Schema, and User
# MAGIC   * 2.4 Creating, Tagging, and Populating Tables
# MAGIC     * 2.4.1 Salaries Table
# MAGIC     * 2.4.2 Salary Bonuses Table
# MAGIC
# MAGIC #### Stage 3: Object-Level Access Grants
# MAGIC * **Task 3:** Providing Object-Level Access Grants
# MAGIC   * 3.1 Catalog Grant
# MAGIC   * 3.2 Schema Grant
# MAGIC   * 3.3 Table Grant
# MAGIC   * 3.4 Query Salaries Table as Secondary Principal
# MAGIC   * 3.5 Query Salary Bonuses Table as Secondary Principal
# MAGIC
# MAGIC #### Stage 4: Security Functions and Masking
# MAGIC * **Task 4:** Security Functions: Masking and Filtering
# MAGIC   * 4.1 Column Masking Functions
# MAGIC   * 4.2 Row Filtering Function
# MAGIC
# MAGIC #### Stage 5: Secure Views
# MAGIC * **Task 5:** Building Secure Views
# MAGIC   * 5.1 Secure Masked View
# MAGIC   * 5.2 Secure Layered View
# MAGIC
# MAGIC #### Stage 6: View Grants
# MAGIC * **Task 6:** Granting Access to Secure Views
# MAGIC   * 6.1 Grant `SELECT` on **salaries_secure** view to **secondary principal**
# MAGIC   * 6.2 Grant `SELECT` on **salaries_multi_secure** view to **secondary principal**
# MAGIC
# MAGIC #### Stage 7: Query Secure Views
# MAGIC * **Task 7:** Query Secure Views
# MAGIC   * 7.1 As Current User
# MAGIC   * 7.2 As Secondary Principal
# MAGIC
# MAGIC #### Stage 8: Security Functions and Grants
# MAGIC * **Task 8:** View Security Functions and Grants
# MAGIC   * 8.1 Describe a few security functions and show grants on some views
# MAGIC
# MAGIC #### Stage 9: Troubleshooting Permissions
# MAGIC * **Task 9:** Permission Issues and Troubleshooting
# MAGIC   * 9.1 Test access using helper function
# MAGIC   * 9.2 Revoke `SELECT` on **salaries** table from **secondary principal**
# MAGIC   * 9.3 Test access again after revoke
# MAGIC
# MAGIC Let us now implement the above tasks.

# COMMAND ----------

# MAGIC %md
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 1: Analyzing Group Membership and Security Context
# MAGIC Analyzing group membership is the first step to implementing secure data governance. This stage will help identify which groups users belong to and how that context impacts downstream data security.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 1:** Check Workspace Security Group Memberships

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 1: Check Workspace Security Group Memberships
# MAGIC Start by reviewing your workspace's security group memberships. The outcome will clarify access tiers for later security policies.

# COMMAND ----------

# TODO
## Check membership in key workspace groups
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Check membership in key workspace groups
# MAGIC spark.sql("""
# MAGIC SELECT
# MAGIC   is_member('users') as is_users_member,
# MAGIC   is_member('admins') as is_admins_member,
# MAGIC   is_member('Users') as is_Users_member_case_sensitive
# MAGIC   """).display()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 2: Data Objects and Tagging
# MAGIC Organize data governance assets by creating a finance catalog and a payroll schema. Tagging ensures easy discovery and traceability of sensitive data.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 2:** Creating and Tagging Data Governance Objects
# MAGIC   * 2.1 Creating and Tagging the Finance Catalog
# MAGIC   * 2.2 Creating and Tagging the Payroll Schema
# MAGIC   * 2.3 Verifying Current Catalog, Schema, and User
# MAGIC   * 2.4 Creating, Tagging, and Populating Tables
# MAGIC     * 2.4.1 Salaries Table
# MAGIC     * 2.4.2 Salary Bonuses Table

# COMMAND ----------

print(f"[6L Lab] ✓ Task 1/9: Workspace security group memberships verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 2: Creating and Tagging Data Governance Objects
# MAGIC
# MAGIC This task creates the core finance catalog and payroll schema, applying relevant business and sensitivity tags.

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.1 Creating and Tagging the Finance Catalog
# MAGIC Let's create a new `db_finance_{your_username}` catalog and tag it for department ownership and purpose.

# COMMAND ----------

# TODO
## Create the finance catalog with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Create the finance catalog with COMMENT
# MAGIC spark.sql(f"""
# MAGIC CREATE CATALOG IF NOT EXISTS {DA.finance_catalog}
# MAGIC COMMENT 'Catalog for central finance and payroll data assets'
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the following cell to add descriptive tags to the `db_finance_{your_username}` catalog for improved governance and data discovery:

# COMMAND ----------

# TODO
## Set descriptive tags for the 'db_finance_{your_username}' catalog

## 1) Define a dictionary of desired tags for the catalog
## <FILL-IN>

## 2) Fetch existing tags on the catalog
## <FILL-IN>

## 3) Unset only keys that already exist (avoids UNSET errors)
## <FILL-IN>

## 4) Set desired values (use backquotes to avoid parser confusion)
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Set descriptive tags for the 'db_finance_{your_username}' catalog
# MAGIC
# MAGIC ## 1) Define a dictionary of desired tags for the catalog
# MAGIC desired_tags = {
# MAGIC     "department": "finance",
# MAGIC     "environment": "production",
# MAGIC     "owner": "payroll_admin",
# MAGIC     "purpose": "financial_data",
# MAGIC }
# MAGIC
# MAGIC ## 2) Fetch existing tags on the catalog
# MAGIC rows = spark.sql("""
# MAGIC   SELECT tag_name, tag_value
# MAGIC   FROM information_schema.catalog_tags
# MAGIC   WHERE catalog_name = 'finance'
# MAGIC """).collect()
# MAGIC existing = {r["tag_name"]: r["tag_value"] for r in rows}
# MAGIC
# MAGIC ## 3) Unset only keys that already exist (avoids UNSET errors)
# MAGIC for key in desired_tags:
# MAGIC     if key in existing:
# MAGIC         spark.sql(f"UNSET TAG ON CATALOG {DA.finance_catalog} `{key}`")
# MAGIC
# MAGIC ## 4) Set desired values (use backquotes to avoid parser confusion)
# MAGIC for key, value in desired_tags.items():
# MAGIC     spark.sql(f"SET TAG ON CATALOG {DA.finance_catalog} `{key}` = `{value}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the below cell to set the `db_finance_{your_username}` catalog as the **default catalog**:

# COMMAND ----------

# TODO
## Set 'db_finance_{your_username}' catalog as the default context for subsequent operations
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Set 'db_finance_{your_username}' catalog as the default context for subsequent operations
# MAGIC spark.sql(f"USE CATALOG {DA.finance_catalog}")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.2 Creating and Tagging the Payroll Schema
# MAGIC Create the `payroll` schema for sensitive compensation data, and tag it for department and data classification.

# COMMAND ----------

# TODO
## Create payroll schema for salary management with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Create payroll schema for salary management with COMMENT
# MAGIC spark.sql("""
# MAGIC CREATE SCHEMA IF NOT EXISTS payroll
# MAGIC COMMENT 'Payroll data with salary and bonus information for finance division'
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the following cell to add descriptive tags to the `payroll` schema for improved governance and data discovery:

# COMMAND ----------

# TODO
## Tag the payroll schema for governance and sensitivity tracking

## 1) Define a dictionary of desired tags for the schema
## <FILL-IN>

## 2) Fetch existing tags on the schema
## <FILL-IN>

## 3) Unset only keys that already exist (avoids UNSET errors)
## <FILL-IN>

## 4) Set desired values (use backquotes to avoid parser confusion)
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Tag the payroll schema for governance and sensitivity tracking
# MAGIC
# MAGIC ## 1) Define a dictionary of desired tags for the schema
# MAGIC desired_tags = {
# MAGIC     "department": "finance",
# MAGIC     "sensitivity": "high",
# MAGIC     "owner": "payroll_team",
# MAGIC     "purpose": "payroll_data",
# MAGIC }
# MAGIC
# MAGIC ## 2) Fetch existing tags on the schema
# MAGIC rows = spark.sql("""
# MAGIC   SELECT tag_name, tag_value
# MAGIC   FROM information_schema.schema_tags
# MAGIC   WHERE schema_name = 'payroll'
# MAGIC """).collect()
# MAGIC existing = {r["tag_name"]: r["tag_value"] for r in rows}
# MAGIC
# MAGIC ## 3) Unset only keys that already exist (avoids UNSET errors)
# MAGIC for key in desired_tags:
# MAGIC     if key in existing:
# MAGIC         spark.sql(f"UNSET TAG ON SCHEMA payroll `{key}`")
# MAGIC
# MAGIC ## 4) Set desired values (use backquotes to avoid parser confusion)
# MAGIC for key, value in desired_tags.items():
# MAGIC     spark.sql(f"SET TAG ON SCHEMA payroll `{key}` = `{value}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the below cell to set the `payroll` schema as the **default schema**:

# COMMAND ----------

# TODO
## Set payroll schema as session default
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Set payroll schema as session default
# MAGIC spark.sql("USE SCHEMA payroll")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.3 Verifying Current Catalog, Schema, and User
# MAGIC Confirm current context to prevent unintentional actions in a wrong catalog or schema.

# COMMAND ----------

# TODO
## Show the active catalog, schema, and current user identity
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Show the active catalog, schema, and current user identity
# MAGIC spark.sql("""
# MAGIC SELECT
# MAGIC   current_catalog() AS `Current Catalog`,
# MAGIC   current_schema() AS `Current Schema`,
# MAGIC   CURRENT_USER() AS `Current User`
# MAGIC """).display()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.4 Creating, Tagging, and Populating Tables
# MAGIC Now create and tag two tables: `salaries` _(main payroll)_ and `salary_bonuses` _(linked bonuses)_.
# MAGIC
# MAGIC ##### 2.4.1 Salaries Table
# MAGIC Design a `salaries` table to capture core compensation data, including sensitive PII.

# COMMAND ----------

# TODO
## Create the salaries table with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Create the salaries table with COMMENT
# MAGIC spark.sql(f"""
# MAGIC CREATE OR REPLACE TABLE {DA.finance_catalog}.payroll.salaries (
# MAGIC   salary_id INT COMMENT 'Employee salary record identifier',
# MAGIC   employee_name STRING COMMENT 'Full employee name',
# MAGIC   ssn STRING COMMENT 'Social Security Number (PII)',
# MAGIC   email STRING COMMENT 'Employee payroll email',
# MAGIC   base_salary DECIMAL(10,2) COMMENT 'Base annual salary',
# MAGIC   region STRING COMMENT 'Employee primary region',
# MAGIC   pay_grade STRING COMMENT 'Assigned pay grade',
# MAGIC   pay_date DATE COMMENT 'Last salary processed date',
# MAGIC   performance_score DECIMAL(3,2) COMMENT 'Last annual performance score'
# MAGIC ) USING DELTA
# MAGIC COMMENT 'Employee salaries with sensitive payroll and PII data'
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the following cell to add descriptive tags to the `salaries` table for improved governance and data discovery:

# COMMAND ----------

# TODO
## Tag salaries table for compliance and regulatory tracking

## 1) Define a dictionary of desired tags for the table
## <FILL-IN>

## 2) Fetch existing tags on the table
## <FILL-IN>

## 3) Unset only keys that already exist (avoids UNSET errors)
## <FILL-IN>

## 4) Set desired values (use backquotes to avoid parser confusion)
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Tag salaries table for compliance and regulatory tracking
# MAGIC
# MAGIC ## 1) Define a dictionary of desired tags for the table
# MAGIC desired_tags = {
# MAGIC     "department": "finance",
# MAGIC     "sensitivity": "high",
# MAGIC     "owner": "payroll_team",
# MAGIC     "contains_pii": "true",
# MAGIC     "purpose": "employee_salary_data",
# MAGIC }
# MAGIC
# MAGIC ## 2) Fetch existing tags on the table
# MAGIC rows = spark.sql("""
# MAGIC   SELECT tag_name, tag_value
# MAGIC   FROM information_schema.table_tags
# MAGIC   WHERE table_name = 'salaries'
# MAGIC """).collect()
# MAGIC existing = {r["tag_name"]: r["tag_value"] for r in rows}
# MAGIC
# MAGIC ## 3) Unset only keys that already exist (avoids UNSET errors)
# MAGIC for key in desired_tags:
# MAGIC     if key in existing:
# MAGIC         spark.sql(f"UNSET TAG ON TABLE salaries `{key}`")
# MAGIC
# MAGIC ## 4) Set desired values (use backquotes to avoid parser confusion)
# MAGIC for key, value in desired_tags.items():
# MAGIC     spark.sql(f"SET TAG ON TABLE salaries `{key}` = `{value}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Now, populate the `salaries` table with some comprehensive test data.
# MAGIC
# MAGIC Complete and run the following cell to perform this task:

# COMMAND ----------

# TODO
## Insert several employee salary records for testing downstream logic
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Insert several employee salary records for testing downstream logic
# MAGIC spark.sql(f"""
# MAGIC INSERT INTO {DA.finance_catalog}.payroll.salaries VALUES 
# MAGIC (1, 'Nancy Gibson', '666-84-2234', 'nancy.gibson@example.com', 84500.00, 'Americas', 'A1', '2025-01-30', 4.2),
# MAGIC (2, 'Andrew Roberts', '900-33-2748', 'andrew.roberts@example.com', 110450.00, 'Americas', 'A2', '2025-02-14', 4.7),
# MAGIC (3, 'Nobu Yagawa', '921-40-2534', 'nobu.yagawa@example.com', 98000.00, 'Asia Pacific', 'A1', '2025-03-10', 4.1),
# MAGIC (4, 'Ines Drechsler', '966-25-0367', 'ines.drechsler@example.com', 156500.00, 'Europe Middle East', 'A3', '2025-04-18', 4.9),
# MAGIC (5, 'Arif Handal', '962-62-8977', 'arif.handal@example.com', 82500.00, 'Europe Middle East', 'A1', '2025-05-22', 3.8),
# MAGIC (6, 'Sarah Johnson', '123-45-6789', 'sarah.johnson@example.com', 125000.00, 'Americas', 'A2', '2025-06-12', 4.5),
# MAGIC (7, 'David Kim', '987-65-4321', 'david.kim@example.com', 93000.00, 'Asia Pacific', 'A1', '2025-07-05', 4.0)
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Let us now verify the table data.
# MAGIC
# MAGIC Complete and run the following cell to query the `salaries` table ordered by the Employee ID:

# COMMAND ----------

# TODO
## Query salaries for validation
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Query salaries for validation
# MAGIC spark.sql(f"SELECT * FROM {DA.finance_catalog}.payroll.salaries ORDER BY salary_id").display()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ##### 2.4.2 Salary Bonuses Table
# MAGIC Create a `salary_bonuses` table tied to salary records to track variable compensation.

# COMMAND ----------

# TODO
## Create salary_bonuses table with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Create salary_bonuses table with COMMENT
# MAGIC spark.sql(f"""
# MAGIC CREATE OR REPLACE TABLE {DA.finance_catalog}.payroll.salary_bonuses (
# MAGIC   bonus_id INT COMMENT 'Recorded bonus payout identifier',
# MAGIC   salary_id INT COMMENT 'Linked employee salary_id',
# MAGIC   bonus_type STRING COMMENT 'Bonus type or category',
# MAGIC   awarded_date DATE COMMENT 'Date bonus awarded',
# MAGIC   expiry_date DATE COMMENT 'Date bonus expires',
# MAGIC   bonus_amount DECIMAL(8,2) COMMENT 'Bonus payment amount',
# MAGIC   active BOOLEAN COMMENT 'Bonus is currently applicable'
# MAGIC ) USING DELTA
# MAGIC COMMENT 'Salary bonuses linked to employee salary records'
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the following cell to add descriptive tags to the `salary_bonuses` table for improved governance and data discovery:

# COMMAND ----------

# TODO
## Tag salary_bonuses table for purpose and related linkage

## 1) Define a dictionary of desired tags for the table
## <FILL-IN>

## 2) Fetch existing tags on the table
## <FILL-IN>

## 3) Unset only keys that already exist (avoids UNSET errors)
## <FILL-IN>

## 4) Set desired values (use backquotes to avoid parser confusion)
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Tag salary_bonuses table for purpose and related linkage
# MAGIC
# MAGIC ## 1) Define a dictionary of desired tags for the table
# MAGIC desired_tags = {
# MAGIC     "department": "finance",
# MAGIC     "sensitivity": "medium",
# MAGIC     "owner": "payroll_team",
# MAGIC     "purpose": "employee_bonus_tracking",
# MAGIC     "related_table": "salaries"
# MAGIC }
# MAGIC
# MAGIC ## 2) Fetch existing tags on the table
# MAGIC rows = spark.sql("""
# MAGIC   SELECT tag_name, tag_value
# MAGIC   FROM information_schema.table_tags
# MAGIC   WHERE table_name = 'salary_bonuses'
# MAGIC """).collect()
# MAGIC existing = {r["tag_name"]: r["tag_value"] for r in rows}
# MAGIC
# MAGIC ## 3) Unset only keys that already exist (avoids UNSET errors)
# MAGIC for key in desired_tags:
# MAGIC     if key in existing:
# MAGIC         spark.sql(f"UNSET TAG ON TABLE salary_bonuses `{key}`")
# MAGIC
# MAGIC ## 4) Set desired values (use backquotes to avoid parser confusion)
# MAGIC for key, value in desired_tags.items():
# MAGIC     spark.sql(f"SET TAG ON TABLE salary_bonuses `{key}` = `{value}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Now, populate the `salary_bonuses` table with some comprehensive test data.
# MAGIC
# MAGIC Complete and run the following cell to perform this task:

# COMMAND ----------

# TODO
## Insert sample bonus data
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Insert sample bonus data
# MAGIC spark.sql(f"""
# MAGIC INSERT INTO {DA.finance_catalog}.payroll.salary_bonuses VALUES
# MAGIC (201, 1, 'Retention', '2025-01-30', NULL, 5000.00, true),
# MAGIC (202, 2, 'Performance', '2025-02-28', NULL, 8000.00, true),
# MAGIC (203, 3, 'Referral', '2025-03-15', NULL, 1000.00, true),
# MAGIC (204, 4, 'Sign-on', '2025-04-22', '2025-12-31', 7000.00, false),
# MAGIC (205, 5, 'Spot Award', '2025-05-27', NULL, 750.00, true),
# MAGIC (206, 6, 'Retention', '2025-06-15', NULL, 8500.00, true),
# MAGIC (207, 7, 'Performance', '2025-07-09', NULL, 3000.00, true)
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Let us now verify the table data.
# MAGIC
# MAGIC Complete and run the following cell to query the `salary_bonuses` table ordered by the Employee ID:

# COMMAND ----------

# TODO
## Query bonus data for validation
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Query bonus data for validation
# MAGIC spark.sql(f"SELECT * FROM {DA.finance_catalog}.payroll.salary_bonuses ORDER BY salary_id").display()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 3: Object-Level Access Grants
# MAGIC Grant explicit access on catalog, schema, and tables to the secondary principal, as enforced by Unity Catalog.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 3:** Providing Object-Level Access Grants
# MAGIC   * 3.1 Catalog Grant
# MAGIC   * 3.2 Schema Grant
# MAGIC   * 3.3 Table Grant
# MAGIC   * 3.4 Query Salaries Table as Secondary Principal
# MAGIC   * 3.5 Query Salary Bonuses Table as Secondary Principal

# COMMAND ----------

print(f"[6L Lab] ✓ Task 2/9: Finance catalog, payroll schema, and tables created and tagged")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 3: Providing Object-Level Access Grants
# MAGIC Grant privileges to a secondary principal so that another user can securely access specific catalog, schema, and table resources.

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.1 Catalog Grant
# MAGIC Grant `db_finance_{your_username}` catalog access to the secondary principal.

# COMMAND ----------

# TODO
## Catalog-level grant
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Catalog-level grant
# MAGIC spark.sql(f"GRANT USE CATALOG ON CATALOG {DA.finance_catalog} TO `{DA.iam.secondary_id}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.2 Schema Grant
# MAGIC Grant `payroll` schema access.

# COMMAND ----------

# TODO
## Schema-level grant
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Schema-level grant
# MAGIC spark.sql(f"GRANT USE SCHEMA ON SCHEMA payroll TO `{DA.iam.secondary_id}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.3 Table Grant
# MAGIC Enable select usage on the main `salaries` table.

# COMMAND ----------

# TODO
## Table-level grant
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Table-level grant
# MAGIC spark.sql(f"GRANT SELECT ON TABLE salaries TO `{DA.iam.secondary_id}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.4 Query Salaries Table as Secondary Principal
# MAGIC Verify that the **secondary principal** can read from the `salaries` table.

# COMMAND ----------

# TODO
## Query salaries as secondary principal
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Query salaries as secondary principal
# MAGIC try:
# MAGIC     DA.run_as_secondary_principal(f"""
# MAGIC         SELECT * FROM {DA.finance_catalog}.payroll.salaries ORDER BY salary_id
# MAGIC     """).display()
# MAGIC except Exception as e:
# MAGIC     print("Error:\n" + str(e))
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.5 Query Salary Bonuses Table as Secondary Principal
# MAGIC Test that `salary_bonuses` is correctly permissioned for the **secondary principal**.

# COMMAND ----------

# TODO
## Query salary_bonuses as secondary principal
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Query salary_bonuses as secondary principal
# MAGIC try:
# MAGIC     DA.run_as_secondary_principal(f"""
# MAGIC         SELECT * FROM {DA.finance_catalog}.payroll.salary_bonuses ORDER BY salary_id
# MAGIC     """).display()
# MAGIC except Exception as e:
# MAGIC     print("Error:\n" + str(e))
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC **Note:**
# MAGIC If you receive an **INSUFFICIENT_PERMISSIONS** error, it is expected because you do not have SELECT permission on the finance.payroll.salary_bonuses table.

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 4: Security Functions and Masking
# MAGIC Implement column masking and row-level security to restrict who can see sensitive salary information.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 4:** Security Functions: Masking and Filtering
# MAGIC   * 4.1 Column Masking Functions
# MAGIC   * 4.2 Row Filtering Function

# COMMAND ----------

print(f"[6L Lab] ✓ Task 3/9: Object-level access grants applied to catalog/schema/tables")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 4: Security Functions: Masking and Filtering
# MAGIC Define masking and filtering functions to apply security rules directly at the column or row level of your data assets.

# COMMAND ----------

# MAGIC %md
# MAGIC #### 4.1 Column Masking Functions
# MAGIC Create masking UDFs for SSN, emails, and base salary. Each function uses a COMMENT.

# COMMAND ----------

# TODO
## Redact SSN with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Redact SSN with COMMENT
# MAGIC spark.sql(f"""
# MAGIC CREATE OR REPLACE FUNCTION redact_ssn(ssn STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Mask SSN for everyone except the secondary principal'
# MAGIC RETURN CASE
# MAGIC   WHEN current_user() = '{DA.iam.secondary_id}' THEN ssn
# MAGIC   ELSE 'XXX-XX-' || right(ssn, 4)
# MAGIC END
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the following cell to create an email masking function to partially obfuscate email addresses using regex replacement.

# COMMAND ----------

# TODO
## Redact email with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Redact email with COMMENT
# MAGIC spark.sql(f"""
# MAGIC CREATE OR REPLACE FUNCTION redact_email(email STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Mask email username portion except for Payroll team and administrators'
# MAGIC RETURN CASE 
# MAGIC   WHEN current_user() = '{DA.iam.secondary_id}' THEN email
# MAGIC   ELSE regexp_replace(email, '^[^@]+', '*****')
# MAGIC END
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the following cell to create an salary masking function to implement salary visibility only for HR team:

# COMMAND ----------

# TODO
## Redact base_salary with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Redact base_salary with COMMENT
# MAGIC spark.sql(f"""
# MAGIC CREATE OR REPLACE FUNCTION redact_base_salary(base_salary STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Mask base salary for everyone except the secondary principal; others see only CONFIDENTIAL'
# MAGIC RETURN CASE
# MAGIC   WHEN current_user() = '{DA.iam.secondary_id}' THEN CAST(base_salary AS STRING)
# MAGIC   ELSE 'CONFIDENTIAL'
# MAGIC END
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 4.2 Row Filtering Function
# MAGIC Apply a region-based filter for highly granular access controls.

# COMMAND ----------

# TODO
## Region-based row filtering with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Region-based row filtering with COMMENT
# MAGIC spark.sql(f"""
# MAGIC CREATE OR REPLACE FUNCTION filter_region(region STRING)
# MAGIC RETURNS BOOLEAN
# MAGIC COMMENT 'Filter salary records based on regional access permissions'
# MAGIC RETURN CASE
# MAGIC   WHEN current_user() = '{DA.iam.secondary_id}' THEN TRUE
# MAGIC   ELSE FALSE
# MAGIC END
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 5: Secure Views
# MAGIC Build layered secure views to enforce masking and row filtering.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 5:** Building Secure Views
# MAGIC   * 5.1 Secure Masked View
# MAGIC   * 5.2 Secure Layered View

# COMMAND ----------

print(f"[6L Lab] ✓ Task 4/9: Column masks and row filter functions defined")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 5: Building Secure Views
# MAGIC Create views that automatically mask or filter sensitive data based on the querying user's identity.

# COMMAND ----------

# MAGIC %md
# MAGIC #### 5.1 Secure Masked View
# MAGIC Generate a view where sensitive columns are masked for most users.

# COMMAND ----------

# TODO
## Create salaries_secure view with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Create salaries_secure view with COMMENT
# MAGIC spark.sql("""
# MAGIC CREATE OR REPLACE VIEW salaries_secure 
# MAGIC COMMENT 'View with all salary columns masked except for secondary principal' AS
# MAGIC SELECT 
# MAGIC   salary_id,
# MAGIC   employee_name,
# MAGIC   redact_ssn(ssn) AS ssn,
# MAGIC   redact_email(email) AS email,
# MAGIC   redact_base_salary(base_salary) AS base_salary,
# MAGIC   region,
# MAGIC   pay_grade,
# MAGIC   pay_date,
# MAGIC   performance_score,
# MAGIC   CURRENT_USER() AS accessed_by,
# MAGIC   CURRENT_TIMESTAMP() AS accessed_at
# MAGIC FROM salaries
# MAGIC ORDER BY salary_id
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 5.2 Secure Layered View
# MAGIC Add region-based row-level security to the previous view.

# COMMAND ----------

# TODO
## Create salaries_multi_secure view with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Create salaries_multi_secure view with COMMENT
# MAGIC spark.sql("""
# MAGIC CREATE OR REPLACE VIEW salaries_multi_secure 
# MAGIC COMMENT 'Multi-layered secure salary view with row filters and all masking applied'
# MAGIC AS
# MAGIC SELECT 
# MAGIC   salary_id,
# MAGIC   employee_name,
# MAGIC   redact_ssn(ssn) AS ssn,
# MAGIC   redact_email(email) AS email,
# MAGIC   redact_base_salary(base_salary) AS base_salary,
# MAGIC   region,
# MAGIC   pay_grade,
# MAGIC   pay_date,
# MAGIC   performance_score,
# MAGIC   CURRENT_USER() AS accessed_by,
# MAGIC   CURRENT_TIMESTAMP() AS accessed_at
# MAGIC FROM salaries_secure
# MAGIC WHERE filter_region(region)
# MAGIC ORDER BY salary_id
# MAGIC """)
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 6: View Grants
# MAGIC Delegate view access to the secondary principal to enforce secure data delivery.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 6:** Granting Access to Secure Views
# MAGIC   * 6.1 Grant `SELECT` on **salaries_secure** view to **secondary principal**
# MAGIC   * 6.2 Grant `SELECT` on **salaries_multi_secure** view to **secondary principal**

# COMMAND ----------

print(f"[6L Lab] ✓ Task 5/9: Secure views (salaries_secure, salary_bonuses_secure) built")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 6: Granting Access to Secure Views
# MAGIC Grant usage of the secure views to a different data consumer.

# COMMAND ----------

# MAGIC %md
# MAGIC #### 6.1 Grant `SELECT` on **'salaries_secure'** View to **'secondary principal'**

# COMMAND ----------

# TODO
## Grant SELECT on salaries_secure with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Grant SELECT on salaries_secure with COMMENT
# MAGIC spark.sql(f"GRANT SELECT ON VIEW salaries_secure TO `{DA.iam.secondary_id}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 6.2 Grant `SELECT` on **'salaries_multi_secure'** View to **'secondary principal'**

# COMMAND ----------

# TODO
## Grant SELECT on salaries_multi_secure with COMMENT
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Grant SELECT on salaries_multi_secure with COMMENT
# MAGIC spark.sql(f"GRANT SELECT ON VIEW salaries_multi_secure TO `{DA.iam.secondary_id}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 7: Query Secure Views
# MAGIC After creating secure views with fine-grained masking and row‑level security, the next step is to test and validate access policies from both the **primary account** and **secondary principal** perspectives.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 7:** Query Secure Views
# MAGIC   * 7.1 As Current User
# MAGIC   * 7.2 As Secondary Principal

# COMMAND ----------

print(f"[6L Lab] ✓ Task 6/9: View grants applied to secure views")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 7: Query Secure Views
# MAGIC Verify that the masking and filtering logic is working by running queries against the secure views from different privilege perspectives.

# COMMAND ----------

# MAGIC %md
# MAGIC #### 7.1 As Current User
# MAGIC Complete and run queries as the **primary user** and examine what information is accessible or masked through the secure views.

# COMMAND ----------

# TODO
## Query salaries_secure
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Query salaries_secure
# MAGIC spark.sql(f"SELECT * FROM {DA.finance_catalog}.payroll.salaries_secure ORDER BY salary_id").display()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# TODO
## Query salaries_multi_secure
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Query salaries_multi_secure
# MAGIC spark.sql(f"SELECT * FROM {DA.finance_catalog}.payroll.salaries_multi_secure ORDER BY salary_id").display()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 7.2 As Secondary Principal
# MAGIC Complete and run queries as the **secondary principal** to confirm that permissions, column masking, and row-level security rules function as intended for privileged users.

# COMMAND ----------

# TODO
## Query salaries_secure as secondary principal
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Query salaries_secure as secondary principal
# MAGIC try:
# MAGIC     DA.run_as_secondary_principal(f"SELECT * FROM {DA.finance_catalog}.payroll.salaries_secure ORDER BY salary_id").display()
# MAGIC except Exception as e:
# MAGIC     print("Error:\n" + str(e))
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC **Note:**
# MAGIC If you receive an **INSUFFICIENT_PERMISSIONS** error, it is expected because you do not have SELECT permission on the finance.payroll.salary_bonuses table.

# COMMAND ----------

# TODO
## Query salaries_multi_secure as secondary principal
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Query salaries_multi_secure as secondary principal
# MAGIC try:
# MAGIC     DA.run_as_secondary_principal(f"SELECT * FROM {DA.finance_catalog}.payroll.salaries_multi_secure ORDER BY salary_id").display()
# MAGIC except Exception as e:
# MAGIC     print("Error:\n" + str(e))
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 8: Security Functions and Grants
# MAGIC Review the definitions and permissions of masking functions and views to confirm that governance, auditability, and enforcement policies are correctly in place.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 8:** View Security Functions and Grants
# MAGIC   * 8.1 Describe a few security functions and show grants on some views

# COMMAND ----------

print(f"[6L Lab] ✓ Task 7/9: Secure view queries verified for primary and secondary principals")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 8: View Security Functions and Grants
# MAGIC
# MAGIC Summarize, display, and inspect the configuration and access rights of security-critical user-defined functions, views, and data objects.

# COMMAND ----------

# MAGIC %md
# MAGIC #### 8.1 Describe a few security functions and show grants on views and tables
# MAGIC Obtain detailed descriptions of applied security functions and verify the grants set on views and tables for proper data governance.

# COMMAND ----------

# TODO
## DESCRIBE the 'redact_base_salary' masking function
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## DESCRIBE the 'redact_base_salary' masking function
# MAGIC spark.sql("DESCRIBE FUNCTION redact_base_salary").show()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# TODO
## DESCRIBE the 'filter_region' filtering function
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## DESCRIBE the 'filter_region' filtering function
# MAGIC spark.sql("DESCRIBE FUNCTION filter_region").show()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# TODO
## SHOW Grants on 'salaries_secure' view
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## SHOW Grants on 'salaries_secure' view
# MAGIC spark.sql("SHOW GRANTS ON VIEW salaries_secure").show()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# TODO
## SHOW Grants on 'salary_bonuses' table
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## SHOW Grants on 'salary_bonuses' table
# MAGIC spark.sql("SHOW GRANTS ON TABLE salary_bonuses").show()
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 9: Troubleshooting Permissions
# MAGIC Ensure the implemented access controls behave as expected: test, revoke, and revalidate access for robust enforcement and troubleshooting.
# MAGIC
# MAGIC Perform the following tasks:
# MAGIC * **Task 9:** Permission Issues and Troubleshooting
# MAGIC   * 9.1 Test access using helper function
# MAGIC   * 9.2 Revoke `SELECT` on **salaries** table from **secondary principal**
# MAGIC   * 9.3 Test access again after revoke

# COMMAND ----------

print(f"[6L Lab] ✓ Task 8/9: Security functions and grants reviewed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 9: Permission Issues and Troubleshooting
# MAGIC Use diagnostics, helper routines, and access revocation to confirm enforcement of security rules, and observe changes in access after adjustments.

# COMMAND ----------

# MAGIC %md
# MAGIC #### 9.1 Test access using helper function
# MAGIC Validate privileges by programmatically testing view/table access for various principals.

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the below cell to test access to the **`salaries_secure`** view with a pre-created **`test_table_access`** helper function in the setup script:

# COMMAND ----------

# TODO
## Test access to the 'salaries_secure' view using the 'DA.test_table_access()' function
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Test access to the 'salaries_secure' view using the 'DA.test_table_access()' function
# MAGIC print(DA.test_table_access(DA.username, DA.finance_catalog, "payroll", "salaries_secure"))
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC Complete and run the below cell to test access to the **`old_salaries`** view with a pre-created **`test_table_access`** helper function in the setup script:

# COMMAND ----------

# TODO
## Test access to the 'old_salaries' view using the 'DA.test_table_access()' function
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Test access to the 'old_salaries' view using the 'DA.test_table_access()' function
# MAGIC print(DA.test_table_access(DA.username, DA.finance_catalog, "payroll", "old_salaries"))
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <div style="background-color:#FFF4E5; border-left:5px solid #FF9F1C; padding:14px 18px; border-radius:6px; margin:8px 0; font-family:Arial,sans-serif;">
# MAGIC
# MAGIC <p style="margin:0 0 8px 0; color:#B85C00; font-size:14px;"><strong>📌 Expected Output — This is Intentional</strong></p>
# MAGIC
# MAGIC <code style="background:#FFE4B5; padding:4px 8px; border-radius:4px; color:#7A3E00; display:inline-block; margin-bottom:10px;">❌ NOT_FOUND: &lt;DA.finance_catalog&gt;.payroll.old_salaries does not exist for user &lt;DA.username&gt;</code>
# MAGIC
# MAGIC <p style="margin:0; color:#333;">The <code>old_salaries</code> view was never created in this lab. The cell exercises the <strong style="color:#B85C00;">NOT_FOUND</strong> branch of <code>DA.test_table_access()</code>, which checks <code>spark.catalog.listTables('payroll')</code> before issuing a <code>SELECT</code> — distinguishing a missing object from a <strong style="color:#B85C00;">PERMISSION_DENIED</strong> error.</p>
# MAGIC
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 9.2 Revoke `SELECT` on **'salaries'** table from **'secondary principal'**
# MAGIC Demonstrate dynamic permissions management by revoking previously granted access from the secondary principal.

# COMMAND ----------

# TODO
## Revoke SELECT on 'salaries' table for 'secondary principal' for bug testing/disconnect
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Revoke SELECT on 'salaries' table for 'secondary principal' for bug testing/disconnect
# MAGIC spark.sql(f"REVOKE SELECT ON TABLE {DA.finance_catalog}.payroll.salaries FROM `{DA.iam.secondary_id}`")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC #### 9.3 Test access again after revoke
# MAGIC Complete and re-run access verification to document and confirm that permissions have been correctly updated and enforced.

# COMMAND ----------

# TODO
## Confirm lack of access after revocation by testing access
## to the 'salaries' table using the 'DA.test_table_access()' function
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## Confirm lack of access after revocation by testing access
# MAGIC ## to the 'salaries' table using the 'DA.test_table_access()' function
# MAGIC print(DA.test_table_access(DA.iam.secondary_id, DA.finance_catalog, "payroll", "salaries"))
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ***

# COMMAND ----------

print(f"[6L Lab] ✓ Task 9/9: Permission troubleshooting scenarios completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up
# MAGIC Run the following cell to drop the **`db_finance_{your_username}`** catalog \(and all of its contents\):

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <div style="border-left: 4px solid #7b1fa2; background: #f3e5f5; padding: 16px 20px; border-radius: 4px; margin: 16px 0;">
# MAGIC     <div style="display: flex; align-items: flex-start; gap: 12px;">
# MAGIC         <span style="font-size: 24px;">📝</span>
# MAGIC         <div>
# MAGIC             <strong style="color: #4a148c; font-size: 1.1em;">Note</strong>
# MAGIC             <p style="margin: 8px 0 0 0; color: #333;">Run the <strong>cell below</strong> ONLY when you're finished with the lab — it drops your <code>db_finance_{your_username}</code> catalog and everything in it. Since this is the <strong>final lab of the course</strong>, running cleanup now is recommended to free workspace storage.</p>
# MAGIC         </div>
# MAGIC     </div>
# MAGIC </div>

# COMMAND ----------

# TODO
## 🗑️ Drop the user-created 'db_finance_{your_username}' catalog and all its contents from the metastore.
## <FILL-IN>

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC <details>
# MAGIC <summary><strong>Click to reveal answer</strong></summary>
# MAGIC
# MAGIC <!-- Hidden source for the Python answer -->
# MAGIC <textarea id="raw-answer-python-display-config-all-catalogs" style="display:none;">
# MAGIC # ANSWER
# MAGIC ## 🗑️ Drop the user-created 'db_finance_{your_username}' catalog and all its contents from the metastore.
# MAGIC spark.sql(f"DROP CATALOG IF EXISTS {DA.finance_catalog} CASCADE")
# MAGIC </textarea>
# MAGIC
# MAGIC <div class="code-block-dark" data-language="python" data-source="raw-answer-python-display-config-all-catalogs"></div>
# MAGIC </details>
# MAGIC
# MAGIC <link href="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/themes/prism-okaidia.min.css" rel="stylesheet" />
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/prism.min.js"></script>
# MAGIC <script src="https://cdnjs.cloudflare.com/ajax/libs/prism/1.29.0/components/prism-python.min.js"></script>
# MAGIC
# MAGIC <script>
# MAGIC (function() {
# MAGIC     document.querySelectorAll('.code-block-dark').forEach(function(block) {
# MAGIC         if (block.getAttribute('data-processed')) return;
# MAGIC         block.setAttribute('data-processed', 'true');
# MAGIC
# MAGIC         // Force python as the default here, since this block is Python code.
# MAGIC         var lang = block.getAttribute('data-language') || 'python';
# MAGIC         var sourceId = block.getAttribute('data-source');
# MAGIC
# MAGIC         // Load Python from hidden textarea and render inside <pre><code class="language-python"> for Prism [web:4][web:159][web:173].
# MAGIC         var raw;
# MAGIC         if (sourceId) {
# MAGIC             var rawEl = document.getElementById(sourceId);
# MAGIC             if (!rawEl) return;
# MAGIC             raw = rawEl.value;
# MAGIC         } else {
# MAGIC             raw = block.textContent;
# MAGIC         }
# MAGIC
# MAGIC         var code = raw.trim();
# MAGIC         var id = 'code-dark-' + Math.random().toString(36).substr(2, 9);
# MAGIC
# MAGIC         block.innerHTML =
# MAGIC             '<div style="position:relative;margin:16px 0;max-width:100%;">' +
# MAGIC                 '<button class="copy-btn" style="position:absolute;top:8px;right:8px;padding:4px 12px;font-size:12px;background:#555;color:#fff;border:1px solid #666;border-radius:4px;cursor:pointer;z-index:10;">Copy</button>' +
# MAGIC                 '<pre style="background:#272822;border-radius:8px;padding:16px;padding-top:40px;overflow-x:auto;margin:0;border:1px solid #444;max-width:100%;box-sizing:border-box;">' +
# MAGIC                     '<code id="' + id + '" class="language-' + lang + '" style="font-family:Consolas,Monaco,monospace;font-size:13px;word-wrap:break-word;white-space:pre-wrap;"></code>' +
# MAGIC                 '</pre>' +
# MAGIC             '</div>';
# MAGIC
# MAGIC         var codeEl = document.getElementById(id);
# MAGIC         codeEl.textContent = code; // Prism highlights <pre><code class="language-python"> blocks [web:14][web:159]
# MAGIC         Prism.highlightElement(codeEl);
# MAGIC
# MAGIC         block.querySelector('.copy-btn').onclick = function() {
# MAGIC             var t = document.createElement('textarea');
# MAGIC             t.value = code;
# MAGIC             document.body.appendChild(t);
# MAGIC             t.select();
# MAGIC             document.execCommand('copy');
# MAGIC             document.body.removeChild(t);
# MAGIC             this.textContent = '✓ Copied!';
# MAGIC             setTimeout(() => this.textContent = 'Copy', 2000);
# MAGIC         };
# MAGIC     });
# MAGIC })();
# MAGIC </script>

# COMMAND ----------

# MAGIC %md
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusion
# MAGIC In this lab, we created and tagged core data objects in Unity Catalog, enforced access control with real-world permission scenarios, and implemented security functions for dynamic data masking and row filtering. We granted and managed permissions for distinct user roles, tested access with secure views, and analyzed privileges using helper utilities. This hands-on lab has prepared you to confidently secure, audit, and govern sensitive data in the Databricks environment.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC &copy; 2026 Databricks, Inc. All rights reserved. Apache, Apache Spark, Spark, the Spark Logo, Apache Iceberg, Iceberg, and the Apache Iceberg logo are trademarks of the <a href="https://www.apache.org/" target="_blank">Apache Software Foundation</a>.<br/><br/><a href="https://databricks.com/privacy-policy" target="_blank">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use" target="_blank">Terms of Use</a> | <a href="https://help.databricks.com/" target="_blank">Support</a>
