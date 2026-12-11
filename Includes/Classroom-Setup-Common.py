# Databricks notebook source
comment = """
==============================================================================================
Configuration for Python, PySpark, DBSQL using Classic Clusters
==============================================================================================

Use this section if you are working on a Classic Cluster using Python, PySpark, or DBSQL.

If your workflow is targeting Serverless Compute or SQL Warehouse and uses the DA object, uncomment all cells
starting from cell 12 onward.

This structure ensures the notebook is configured appropriately for your selected environment,
preventing conflicts and supporting seamless operation across different cluster types.

==============================================================================================
"""

# COMMAND ----------

# MAGIC %pip install --quiet databricks-sql-connector
# MAGIC # NOTE: `faker` was removed — it was never used (all demo/lab data is hard-coded
# MAGIC # INSERT … VALUES). `databricks-sql-connector` IS required (secondary-principal
# MAGIC # connection + DA.run_as_secondary_principal in Demo 5 / 6L). For an extra speedup
# MAGIC # you can install it as a cluster library / in the cluster environment instead of
# MAGIC # this per-session %pip; it is kept here so the notebook is self-contained.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from databricks import sql
from databricks.sdk import WorkspaceClient

# Databricks Learn: Free Edition has no Vocareum-provisioned secondary principal, warehouse name,
# or account-level governed tags, so the classroom setup creates or reuses them in the learner's
# own workspace. Every step is idempotent.
LEARN_SECONDARY_PRINCIPAL_NAME = "learn_governance_secondary"
LEARN_SECONDARY_SECRET_LIFETIME_SECONDS = 12 * 60 * 60
LEARN_SECONDARY_SECRETS_TO_KEEP = 3
LEARN_GOVERNED_TAGS = {
    "pii": ["ssn", "email", "address"],
    "classification": ["confidential", "salary_masked"],
    "geo_access": ["region_filter"],
    "environment": ["production"],
    "cost_center": ["hr"],
    "data_quality": ["certified"],
}


def _learn_resolve_warehouse(w):
    warehouses = list(w.warehouses.list())
    for warehouse in warehouses:
        if warehouse.name == "Serverless Starter Warehouse":
            return warehouse
    candidates = [wh for wh in warehouses if wh.enable_serverless_compute] or warehouses
    if not candidates:
        raise RuntimeError(
            "This course needs a SQL warehouse. Create a serverless SQL warehouse under SQL Warehouses, then run this cell again."
        )
    return candidates[0]


def _learn_ensure_secondary_principal(w, warehouse):
    import time
    from databricks.sdk.service import iam

    matches = list(w.service_principals.list(filter=f'displayName eq "{LEARN_SECONDARY_PRINCIPAL_NAME}"'))
    if matches:
        principal = matches[0]
    else:
        principal = w.service_principals.create(
            display_name=LEARN_SECONDARY_PRINCIPAL_NAME,
            active=True,
            entitlements=[iam.ComplexValue(value="workspace-access"), iam.ComplexValue(value="databricks-sql-access")],
        )
        print(f"[Learn] Created the secondary principal {LEARN_SECONDARY_PRINCIPAL_NAME} ({principal.application_id}).")
    w.permissions.update(
        "warehouses",
        warehouse.id,
        access_control_list=[
            iam.AccessControlRequest(
                service_principal_name=principal.application_id, permission_level=iam.PermissionLevel.CAN_USE
            )
        ],
    )
    # Notebooks can't mint on-behalf-of tokens, so the principal signs in with its own OAuth secret.
    # Keep the newest few secrets so other open lesson sessions keep working, and stay under the per-principal limit.
    secrets_path = f"/api/2.0/accounts/servicePrincipals/{principal.id}/credentials/secrets"
    existing = sorted(
        w.api_client.do("GET", secrets_path).get("secrets", []), key=lambda s: s.get("create_time", ""), reverse=True
    )
    for stale in existing[LEARN_SECONDARY_SECRETS_TO_KEEP - 1:]:
        w.api_client.do("DELETE", f"{secrets_path}/{stale['id']}")
    created = w.api_client.do("POST", secrets_path, body={"lifetime": f"{LEARN_SECONDARY_SECRET_LIFETIME_SECONDS}s"})
    return principal, created["secret"]


def _learn_connect_as_secondary(warehouse, principal, secret):
    import time
    from databricks.sdk.core import Config, oauth_service_principal

    host = warehouse.odbc_params.hostname

    def credentials_provider():
        return oauth_service_principal(
            Config(host=f"https://{host}", client_id=principal.application_id, client_secret=secret)
        )

    for attempt in range(12):
        try:
            return sql.connect(
                server_hostname=host, http_path=warehouse.odbc_params.path, credentials_provider=credentials_provider
            )
        except Exception:
            # A new secret can take a few seconds to become usable.
            if attempt == 11:
                raise
            time.sleep(5)


def _learn_ensure_governed_tags(w):
    try:
        response = w.api_client.do("GET", "/api/2.1/tag-policies")
        existing = {policy["tag_key"]: policy for policy in response.get("tag_policies", [])}
        for key, values in LEARN_GOVERNED_TAGS.items():
            policy = existing.get(key)
            if policy is None:
                w.api_client.do(
                    "POST", "/api/2.1/tag-policies", body={"tag_key": key, "values": [{"name": v} for v in values]}
                )
                print(f"[Learn] Created the governed tag {key}.")
                continue
            current = [value["name"] for value in policy.get("values", [])]
            missing = [v for v in values if v not in current]
            if current and missing:
                w.api_client.do(
                    "PATCH",
                    f"/api/2.1/tag-policies/{key}",
                    query={"update_mask": "values"},
                    body={"tag_key": key, "values": [{"name": v} for v in current + missing]},
                )
                print(f"[Learn] Added {', '.join(missing)} to the allowed values of the governed tag {key}.")
    except Exception as e:
        print(
            "[Learn] ⚠ Couldn't check the governed tags this course uses "
            f"({', '.join(LEARN_GOVERNED_TAGS)}): {type(e).__name__}: {str(e)[:200]}"
        )

@DBAcademyHelper.add_init
def init_general(self):
    self.new_dims = False

    # Databricks Learn: resolve the learner's warehouse and the course's secondary principal,
    # which Vocareum supplied through ops.meta and a secret scope.
    warehouse = _learn_resolve_warehouse(self.workspace)
    self.warehouse_name = warehouse.name
    secondary, secondary_secret = _learn_ensure_secondary_principal(self.workspace, warehouse)
    self.iam.secondary = secondary.display_name
    _learn_ensure_governed_tags(self.workspace)

    # 🔒 Establish Secondary-User SQL Warehouse Connection (self.connection)
    self.connection = _learn_connect_as_secondary(warehouse, secondary, secondary_secret)

    # 🔎 Lookup Data Source ID for SQL Warehouse matching self.warehouse_name
    w = WorkspaceClient()
    data_source_id = None

    for ds in w.data_sources.list():
        if ds.name == self.warehouse_name:   # ✅ reuse self.warehouse_name here
            data_source_id = ds.id
            break

    if not data_source_id:
        raise ValueError(f"Data source ID for '{self.warehouse_name}' not found! Check if it exists.")

    # ✅ Save back only the Warehouse ID (name is already known/set)
    self.warehouse_id = data_source_id

    self.user_home_path = f"/Workspace/Users/{self.username}/"

    # Application (client) ID of the secondary principal, which is its SQL principal name
    self.iam.secondary_id = secondary.application_id

# COMMAND ----------

from typing import Any, Dict, List, Optional, Sequence, Union

@DBAcademyHelper.add_method
def run_as_secondary_principal(self, sqlQuery: str,
                     args: Optional[Union[Dict[str, Any], Sequence[Any]]] = None,
                     **kwargs: Any):
    """
    Execute SQL as the configured Secondary Principal via DA.connection, emulating spark.sql.
    Signature-compatible with spark.sql(sqlQuery, args=None, **kwargs) and returns a PySpark DataFrame.
    """
    try:
        # Apply Python string formatting if kwargs are provided (matches spark.sql behavior with kwargs)
        # Note: follows Spark's experimental kwargs formatting semantics.
        if kwargs:
            sql_to_exec = sqlQuery.format(**kwargs)
        else:
            sql_to_exec = sqlQuery
    
        data = []

        # Prepare parameter style for DB-API:
        # - If args is a dict, expect named parameters in the SQL like :name
        # - If args is a list/tuple, expect positional markers like ?
        with self.connection.cursor() as cursor:
            if args is None:
                cursor.execute(sql_to_exec)
            else:
                cursor.execute(sql_to_exec, args)

            rows = cursor.fetchall()
            # desc = cursor.description or []
            cols = [d for d in cursor.description]

            # Defensive cleanup: ensure plain tuples and plain str column names
            rows = [tuple(r) for r in rows]
            cols = [str(c).split(",")[0][2:-1] for c in cols]
            
            for row in rows:
                data.append(row)

            # Create Spark DataFrame from the result set and columns
            df = spark.createDataFrame(data, schema=cols)

        # Return a Spark DataFrame (same return type as spark.sql)
        return df
    
    except Exception as e:
        # Re-raise to mark the task as failed
        raise

# COMMAND ----------

@DBAcademyHelper.add_method
def test_table_access(self, user_id, catalog, schema, table):
    full_name = f"{catalog}.{schema}.{table}"
    
    if user_id == self.iam.secondary_id:
        try:
            # Check existence using self.run_as_secondary_principal
            exists_result = self.run_as_secondary_principal(
                f"SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_CATALOG = '{catalog}' AND TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'"
            )
            exists = exists_result and len(exists_result) > 0
            if not exists:
                return f"❌ NOT_FOUND: {full_name} does not exist for user {user_id}"
            
            count_result = self.run_as_secondary_principal(
                f"SELECT COUNT(*) FROM {full_name}"
            )
            count = count_result if count_result else 0
            return f"✅ SUCCESS: Can access {full_name} as {user_id} - Count: {count}"
            
        except Exception as e:
            error_msg = str(e)
            if "PERMISSION_DENIED" in error_msg or "[CANNOT_INFER_EMPTY_SCHEMA]" in error_msg:
                return f"❌ PERMISSION_DENIED: Missing permissions for {full_name} as {user_id}"
            else:
                return f"❌ ERROR: {error_msg[:100]}..."
    else:
        # if not spark._jsparkSession.catalog().tableExists(full_name):
        #     return f"❌ NOT_FOUND: {full_name} does not exist for user {user_id}"
        tables = [t.name for t in spark.catalog.listTables(schema)]
        if table not in tables:
            return f"❌ NOT_FOUND: {full_name} does not exist for user {user_id}"
        try:
            result = spark.sql(f"SELECT COUNT(*) FROM {full_name}").collect()
            return f"✅ SUCCESS: Can access {full_name} as {user_id} - Count: {result}"
        except Exception as e:
            error_msg = str(e)
            if "PERMISSION_DENIED" in error_msg:
                return f"❌ PERMISSION_DENIED: Missing permissions for {full_name} as {user_id}"
            else:
                return f"❌ ERROR: {error_msg[:100]}..."

# COMMAND ----------

# ┌───────────────────────────────────────────────────────────────────┐
# | Convert a string to a safe name string supported in Unity Catalog |
# └───────────────────────────────────────────────────────────────────┘
import re

@DBAcademyHelper.add_method
def uc_safename(self, name: str) -> str:
    """
    Convert an arbitrary string into a Unity Catalog-safe identifier.
    Reference:
    - https://docs.databricks.com/en/sql/language-manual/sql-ref-names.html
    Strategy:
    - Strip domain part after '@'
    - Remove characters not allowed by Unity Catalog:
      '.', space, '/', ASCII control chars (0x00-0x1F), and DELETE (0x7F)
    - Enforce a stricter internal convention:
      keep only letters, digits, underscore, and hyphen (a-z, 0-9, _, -)
    - Convert to lowercase
    - Truncate to max 255 characters
    """
    name = name.split('@')[0]
    uc_disallowed = r'[ ./\x00-\x1F\x7F]'
    name_no_uc_bad = re.sub(uc_disallowed, '', name)
    cleaned = re.sub(r'[^A-Za-z0-9_-]', '', name_no_uc_bad)
    return cleaned.lower()[0:255]

# COMMAND ----------

# ┌──────────────────────────────────────┐
# | Catalog name for "base" user catalog |
# └──────────────────────────────────────┘

@DBAcademyHelper.add_method
def gen_catalog_name(self, name: str = "sample") -> str:
    """
    Generate a Unity Catalog-safe catalog name for the current user.

    - Uses a base name (default: "sample"), lowercased if provided
    - Appends a UC-safe version of the current_user()
    - Pattern: db_<safe_name>_<safe_current_user>
    """
    if name == "":
        name = "sample"
    else:
        name = name.lower()

    current_user = spark.sql("SELECT current_user()").collect()[0][0]

    return f"db_{self.uc_safename(name)}_{self.uc_safename(current_user)}"

# COMMAND ----------

# ┌──────────────────────────────────────────────────────────────────────┐
# | Idempotency check: are Demo 3's office_catalog objects already built?|
# └──────────────────────────────────────────────────────────────────────┘

@DBAcademyHelper.add_method
def office_catalog_objects_exist(self) -> bool:
    # Returns True when the catalog/schema/tables/views built by the
    # Demo 3 setup job are already present, so Setup-4 / Setup-5 can
    # skip the heavy job. Requires at least 4 of the 8 expected
    # tables+views to be present (tolerates a partial state but still
    # treats a near-empty catalog as missing).
    try:
        expected = (
            "'employees', 'employee_benefits', "
            "'manager_employee_summary', 'department_performance_insights', "
            "'hr_master', 'hr_americas', "
            "'hr_asia_pacific', 'hr_europe_middle_east'"
        )
        rows = spark.sql(f"""
            SELECT COUNT(*) AS n
            FROM {self.office_catalog}.information_schema.tables
            WHERE table_schema = 'hr'
              AND table_name IN ({expected})
        """).collect()
        return rows[0]["n"] >= 4
    except Exception:
        return False

# COMMAND ----------

# Create a python DA object from the dbacademy.ops.meta table
DA = DBAcademyHelper()
DA.init()
DA.office_catalog = DA.gen_catalog_name("office")
DA.finance_catalog = DA.gen_catalog_name("finance")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Expose DA's computed (non-meta) string attributes to SQL via a temp view.
# These are the values added at runtime that are NOT in dbacademy.ops.meta:
#   office_catalog, finance_catalog, secondary_principal_catalog_name,
#   warehouse_id, user_home_path, iam_secondary_id  (dots -> underscores).
# Objects (DA.workspace, DA.connection) and non-strings are filtered out;
# methods never appear (they live on the class, not the instance dict).
# The pure-SQL cell below reads da_extras and then drops it.
# ---------------------------------------------------------------------------
# Databricks Learn: there is no ops.meta table, so every DA string value goes through da_extras.
meta_keys = set()

extras = {
    k.replace(".", "_"): DA[k]
    for k in DA
    if isinstance(DA[k], str) and k not in meta_keys
}

# Two-column (key, value) view; explicit schema keeps it valid even if empty.
(spark.createDataFrame(list(extras.items()), schema="key STRING, value STRING")
      .createOrReplaceTempView("da_extras"))

# COMMAND ----------

# - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -

# COMMAND ----------

# MAGIC %sql
# MAGIC /*
# MAGIC ===================================================================================
# MAGIC Configuration for PySpark & SQL Warehouse using Serverless Compute
# MAGIC ===================================================================================
# MAGIC
# MAGIC If your workflow uses Serverless Compute or runs within SQL Warehouse or with PySpark with the DA object, uncomment all code cells from cell 12 through the end of the notebook.
# MAGIC
# MAGIC Additionally, comment out all preceding cells (cells 1–5), as these are tailored for Classic
# MAGIC Clusters and should not be run in this environment.
# MAGIC
# MAGIC This approach enables easy switching between Classic and Serverless/SQL Warehouse modes,
# MAGIC and supports best practices for environment setup.
# MAGIC
# MAGIC ===================================================================================
# MAGIC */
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- THIS CODE BLOCK CREATES THE DA SQL VARIABLE FOR USER INFORMATION FROM THE DBACADEMY.OPS.META TABLE.
# MAGIC -- USE THIS LIKE THE PYTHON DA OBJECT BUT WITHIN SQL SO THIS WILL RUN ON A SQL WAREHOUSE.
# MAGIC --
# MAGIC -- The map is built from TWO sources so its key/value pairs match the Python DA object:
# MAGIC --   (1) every row from dbacademy.ops.meta            (dots -> underscores)
# MAGIC --   (2) the runtime-computed extras exposed by the da_extras temp view
# MAGIC --       (office_catalog, finance_catalog, warehouse_id, iam_secondary_id, ...)
# MAGIC -- The extras are filtered to keys NOT already in meta, so map_concat never sees a
# MAGIC -- duplicate key. The da_extras view is dropped once the variable is set.
# MAGIC
# MAGIC -- Create SQL dictionary var (map)
# MAGIC DECLARE OR REPLACE DA MAP<STRING,STRING>;
# MAGIC
# MAGIC -- Combine meta rows + runtime extras into the DA variable
# MAGIC SET VAR DA = (
# MAGIC   SELECT map_from_arrays(collect_list(key), collect_list(value))
# MAGIC   FROM da_extras
# MAGIC );
# MAGIC
# MAGIC DROP VIEW IF EXISTS da_extras;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- -- - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -

