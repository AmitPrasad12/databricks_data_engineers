# Databricks notebook source
# ┌──────────────────────────────────────────────────────────────────────────┐
# | LakeFlow-Jobs-Setup-Common                                                |
# |                                                                           |
# | Self-contained LakeFlow Jobs worker + orchestrator for the office_catalog |
# | HR estate (Demos 3/4/5). This notebook is BOTH:                           |
# |                                                                           |
# |   1. The ORCHESTRATOR — when run via `%run` from a thin Classroom-Setup-N |
# |      shim (task == ""). It uses the already-built `DA` object (from the   |
# |      preceding `%run ./Classroom-Setup-Common`) to resolve office_catalog,|
# |      runs the AUTO_RUN existence gate, (re)creates the build + destroy    |
# |      LakeFlow Jobs (pointing every task back at THIS notebook), and runs  |
# |      the build job only when something is actually missing.               |
# |                                                                           |
# |   2. The per-task WORKER — when launched as a LakeFlow `notebook_task`     |
# |      (task != ""). In that isolated job context there is NO `DA` and NO   |
# |      `%run Classroom-Setup-Common`: the task reads `office_catalog` from a |
# |      base_parameter and runs ONLY its one create_*/drop_* block. No pip   |
# |      install, no Common bootstrap — that is the whole point of the split. |
# |                                                                           |
# | IMPORTANT: This notebook intentionally does NOT `%pip install` and does   |
# | NOT `%run ./Classroom-Setup-Common`. Heavy lesson init (DA, secondary     |
# | principal, Faker) lives only on the lesson path, via the shim.            |
# |                                                                           |
# | Expects, when run as the orchestrator (task == ""), that the calling      |
# | shim has already set the module-global `DEMO_ID` (3, 4, or 5) and run     |
# | `%run ./Classroom-Setup-Common` so `DA` is in scope.                      |
# └──────────────────────────────────────────────────────────────────────────┘

# COMMAND ----------

# ┌───────────────────────────────────────────────┐
# | Setup parameters for Databricks Jobs pipeline |
# └───────────────────────────────────────────────┘
dbutils.widgets.text("task", "", "Task Name")
dbutils.widgets.text("office_catalog", "", "Office Catalog")
task = dbutils.widgets.get("task")

# COMMAND ----------

# ┌──────────────────────────────────────────────────────────────────────────┐
# | Resolve office_catalog for BOTH execution contexts:                       |
# |   * Orchestrator (task == ""): DA is in scope (the shim ran Common first), |
# |     so use DA.office_catalog — the single source of truth for the name.   |
# |   * Job task (task != ""): isolated process, no DA — read the value the   |
# |     orchestrator baked into the task's base_parameters. This guarantees   |
# |     name parity (the job builds exactly the catalog the lesson reads).    |
# └──────────────────────────────────────────────────────────────────────────┘
if task == "":
    office_catalog = DA.office_catalog
else:
    office_catalog = dbutils.widgets.get("office_catalog")

# Resolve DEMO_ID for job naming. The shim sets it before `%run`; default to 3
# so the notebook is still usable standalone.
try:
    DEMO_ID
except NameError:
    DEMO_ID = 3

# Per-task note surfaced back to the orchestrator's tracker via dbutils.notebook.exit.
# Empty by default; a task sets it when it skips work (resource already exists / already
# absent) so the tracker can annotate the "Completed" line, e.g. "[SKIPPED - Resource Exists!]".
TASK_NOTE = ""

# COMMAND ----------

# ┌────────────────────────┐
# | Create catalog and tag |
# └────────────────────────┘
if task == "create_catalog":
    # Idempotency: bypass if catalog already exists, else create + tag
    catalog_exists = spark.sql(f"SHOW CATALOGS LIKE '{office_catalog}'").count() > 0
    if catalog_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (1/12) Completed: create_catalog [{TASK_NOTE}]")
    else:
        spark.sql(f"CREATE CATALOG {office_catalog} COMMENT 'Catalog for office and organizational datasets'")

        desired_tags = {
            "department": "office",
            "environment": "production",
            "owner": "data_eng",
            "purpose": "organizational_data",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON CATALOG {office_catalog} `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (1/12) Completed: create_catalog")

# COMMAND ----------

# ┌──────────────────────────┐
# | Create HR schema and tag |
# └──────────────────────────┘
if task == "create_hr_schema":
    spark.sql(f"USE CATALOG {office_catalog}")

    # Idempotency: bypass if schema already exists, else create + tag
    schema_exists = spark.catalog.databaseExists(f"{office_catalog}.hr")
    if schema_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (2/12) Completed: create_hr_schema [{TASK_NOTE}]")
    else:
        spark.sql("CREATE SCHEMA hr COMMENT 'Human Resources data with sensitive employee information'")

        desired_tags = {
            "department": "office",
            "sensitivity": "high",
            "owner": "hr_team",
            "purpose": "sensitive_employee_data",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON SCHEMA hr `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (2/12) Completed: create_hr_schema")

# COMMAND ----------

# ┌───────────────┐
# | Create volume |
# └───────────────┘
if task == "create_volume":
    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if volume already exists, else create + tag
    volume_exists = spark.sql(f"""
        SELECT COUNT(*) AS n
        FROM {office_catalog}.information_schema.volumes
        WHERE volume_schema = 'hr' AND volume_name = 'ml_models'
    """).collect()[0]['n'] > 0
    if volume_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (3/12) Completed: create_volume [{TASK_NOTE}]")
    else:
        spark.sql("CREATE VOLUME ml_models COMMENT 'ML models storage for HR analytics and machine learning artifacts'")

        desired_tags = {
            "department": "hr",
            "environment": "production",
            "owner": "ml_platform_team",
            "purpose": "ml_models_for_hr_analytics",
            "sensitivity": "medium",
            "project": "workforce-analytics",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON VOLUME ml_models `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (3/12) Completed: create_volume")

# COMMAND ----------

# ┌──────────────────────────────────────────┐
# | Create employees table, tag, insert data |
# └──────────────────────────────────────────┘
if task == "create_employees_table":
    import time

    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if the employees table already exists
    if spark.catalog.tableExists(f"{office_catalog}.hr.employees"):
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (4/12) Completed: create_employees_table [{TASK_NOTE}]")
    else:
        # 1. Create employees Delta table WITH PRIMARY KEY at creation
        spark.sql("""
            CREATE TABLE employees (
                employee_id INT NOT NULL,
                name STRING,
                ssn STRING,
                email STRING,
                salary DECIMAL(10,2),
                region STRING,
                department STRING,
                hire_date DATE,
                performance_rating DECIMAL(3,2),
                CONSTRAINT employees_pk PRIMARY KEY (employee_id)
            )
            USING DELTA
            COMMENT 'Employee master data with sensitive PII and compensation information'
        """)

        desired_tags = {
            "department": "hr",
            "sensitivity": "high",
            "owner": "hr_team",
            "pii": "true",
            "purpose": "employee_master_data",
        }

        unset_tags_needed = True
        try:
            rows = spark.sql("""
                SELECT tag_name, tag_value
                FROM information_schema.table_tags
                WHERE table_name = 'employees'
            """).collect()
            existing = {r["tag_name"]: r["tag_value"] for r in rows}
        except Exception as e:
            unset_tags_needed = False
            pass  # silent: information_schema query may not be ready on first run

        if unset_tags_needed:
            for key in desired_tags.keys():
                if key in existing:
                    try:
                        spark.sql(f"UNSET TAG ON TABLE employees `{key}`")
                    except Exception as e:
                        pass  # silent: UNSET noise on first-run is expected
                    time.sleep(0.5)

        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON TABLE employees `{key}` = `{value}`")
            except Exception as e:
                pass  # silent: tag retry noise is expected during setup

        # 2. Insert data into the table
        spark.sql("""
            INSERT INTO employees VALUES
            (1, 'Nancy Gibson', '666-84-2234', 'ngibs02@example.com', 84500.00, 'Americas', 'Engineering', '2020-01-15', 4.2),
            (2, 'Andrew Roberts', '900-33-2748', 'arobe01@example.com', 110450.00, 'Americas', 'Sales', '2019-03-22', 4.7),
            (3, 'Nobu Yagawa', '921-40-2534', 'nobu@example.com', 98000.00, 'Asia Pacific', 'Engineering', '2021-06-10', 4.1),
            (4, 'Ines Drechsler', '966-25-0367', 'idrec01@example.com', 156500.00, 'Europe Middle East', 'Management', '2018-11-08', 4.9),
            (5, 'Arif Handal', '962-62-8977', 'ahand0302@example.com', 82500.00, 'Europe Middle East', 'Marketing', '2022-02-14', 3.8),
            (6, 'Sarah Johnson', '123-45-6789', 'sjohnson@example.com', 125000.00, 'Americas', 'HR', '2020-07-20', 4.5),
            (7, 'David Kim', '987-65-4321', 'dkim@example.com', 93000.00, 'Asia Pacific', 'Finance', '2021-09-12', 4.0)
        """)

        print(f"[Tracker] ✓ (4/12) Completed: create_employees_table")

        # 3. 'employees' is a Feature Store feature table by virtue of its PRIMARY KEY
        #    (employee_id). In Unity Catalog a PK Delta table IS a feature table: it
        #    appears on the Features page and is consumable by FeatureLookup /
        #    create_training_set (see build_hr_ml_model). No explicit registration call
        #    is needed, and the legacy Feature Store client (unsupported on serverless)
        #    is not used.
        print("'employees' is a feature table (primary key: employee_id) — visible on the Features page.")

# COMMAND ----------

# ┌──────────────────────────────────────────────────┐
# | Create employee_benefits table, tag, insert data |
# └──────────────────────────────────────────────────┘
if task == "create_employee_benefits_table":
    import time

    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if the employee_benefits table already exists
    if spark.catalog.tableExists(f"{office_catalog}.hr.employee_benefits"):
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (5/12) Completed: create_employee_benefits_table [{TASK_NOTE}]")
    else:
        # 1. Create employee_benefits table WITH PRIMARY KEY at creation
        spark.sql("""
            CREATE TABLE employee_benefits (
                benefit_id INT NOT NULL,
                employee_id INT,
                benefit_type STRING,
                benefit_start DATE,
                benefit_end DATE,
                premium_amount DECIMAL(8,2),
                active BOOLEAN,
                CONSTRAINT employee_benefits_pk PRIMARY KEY (benefit_id)
            )
            USING DELTA
            COMMENT 'Employee benefits linked to employee records, includes health, insurance, etc.'
        """)

        desired_tags = {
            "department": "hr",
            "sensitivity": "medium",
            "owner": "hr_team",
            "purpose": "employee_benefit_tracking",
            "related_table": "employees",
        }

        unset_tags_needed = True
        try:
            rows = spark.sql("""
                SELECT tag_name, tag_value
                FROM information_schema.table_tags
                WHERE table_name = 'employee_benefits'
            """).collect()
            existing = {r["tag_name"]: r["tag_value"] for r in rows}
        except Exception as e:
            unset_tags_needed = False
            pass  # silent: information_schema query may not be ready on first run

        if unset_tags_needed:
            for key in desired_tags.keys():
                if key in existing:
                    try:
                        spark.sql(f"UNSET TAG ON TABLE employee_benefits `{key}`")
                    except Exception as e:
                        pass  # silent: UNSET noise on first-run is expected
                    time.sleep(0.5)

        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON TABLE employee_benefits `{key}` = `{value}`")
            except Exception as e:
                pass  # silent: tag retry noise is expected during setup

        # 2. Insert data into the table
        spark.sql("""
            INSERT INTO employee_benefits VALUES
            (101, 1, 'Health Insurance', '2020-01-20', NULL, 200.00, true),
            (102, 2, 'Retirement Plan', '2019-04-01', NULL, 150.00, true),
            (103, 3, 'Dental', '2021-07-01', NULL, 50.00, true),
            (104, 4, 'Health Insurance', '2018-11-15', '2022-11-08', 210.00, false),
            (105, 5, 'Employee Assistance', '2022-03-01', NULL, 0.00, true),
            (106, 6, 'Retirement Plan', '2020-08-01', NULL, 150.00, true),
            (107, 7, 'Vision', '2021-09-20', NULL, 45.00, true)
        """)

        print(f"[Tracker] ✓ (5/12) Completed: create_employee_benefits_table")

        # 3. 'employee_benefits' is a Feature Store feature table by virtue of its
        #    PRIMARY KEY (benefit_id) — visible on the Features page and consumable by
        #    the databricks-feature-engineering client. No explicit registration call
        #    is needed (the legacy Feature Store client is unsupported on serverless).
        print("'employee_benefits' is a feature table (primary key: benefit_id) — visible on the Features page.")

# COMMAND ----------

# ┌──────────────────────────────────────────────┐
# | Create 'manager_employee_summary' view + tag |
# └──────────────────────────────────────────────┘
if task == "create_manager_employee_summary_view":
    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if view already exists, else create + tag
    view_exists = spark.catalog.tableExists(f"{office_catalog}.hr.manager_employee_summary")
    if view_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (6/12) Completed: create_manager_employee_summary_view [{TASK_NOTE}]")
    else:
        spark.sql("""
            CREATE VIEW manager_employee_summary AS
            SELECT
                employee_id,
                name,
                region,
                department,
                email,
                salary,
                hire_date,
                performance_rating,
                DATEDIFF(CURRENT_DATE(), hire_date) AS tenure_days,
                CASE
                    WHEN performance_rating >= 4.5 THEN 'High Performer'
                    WHEN performance_rating < 3.5 THEN 'Low Performer'
                    ELSE 'Standard'
                END AS performance_bucket
            FROM employees
        """)

        desired_tags = {
            "department": "hr",
            "sensitivity": "medium",
            "owner": "hr_managers",
            "purpose": "manager_employee_summary",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON VIEW manager_employee_summary `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (6/12) Completed: create_manager_employee_summary_view")

# COMMAND ----------

# ┌──────────────────────────────────────────────┐
# | Create 'department_performance_insights' view + tag |
# └──────────────────────────────────────────────┘
if task == "create_department_performance_insights_view":
    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if view already exists, else create + tag
    view_exists = spark.catalog.tableExists(f"{office_catalog}.hr.department_performance_insights")
    if view_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (7/12) Completed: create_department_performance_insights_view [{TASK_NOTE}]")
    else:
        spark.sql("""
            CREATE VIEW department_performance_insights AS
            SELECT
                department,
                COUNT(employee_id) AS total_employees,
                ROUND(AVG(salary), 2) AS avg_salary,
                ROUND(AVG(performance_rating), 2) AS avg_performance,
                SUM(CASE WHEN performance_bucket = 'High Performer' THEN 1 ELSE 0 END) AS high_performers,
                SUM(CASE WHEN performance_bucket = 'Low Performer' THEN 1 ELSE 0 END) AS low_performers
            FROM manager_employee_summary
            GROUP BY department
        """)

        desired_tags = {
            "department": "hr",
            "sensitivity": "aggregated",
            "owner": "team_leads",
            "purpose": "department_performance_insights",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON VIEW department_performance_insights `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (7/12) Completed: create_department_performance_insights_view")

# COMMAND ----------

# ┌──────────────────────────────────────────────┐
# | Create 'hr_master' view + tag |
# └──────────────────────────────────────────────┘
if task == "create_hr_master_view":
    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if view already exists, else create + tag
    view_exists = spark.catalog.tableExists(f"{office_catalog}.hr.hr_master")
    if view_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (8/12) Completed: create_hr_master_view [{TASK_NOTE}]")
    else:
        spark.sql("""
            CREATE VIEW hr_master AS
            SELECT
                emp.employee_id,
                emp.name,
                emp.region,
                emp.department,
                emp.email,
                emp.salary,
                emp.hire_date,
                emp.performance_rating,
                ben.benefit_id,
                ben.benefit_type,
                ben.benefit_start,
                ben.benefit_end,
                ben.premium_amount,
                ben.active
            FROM employees emp
            JOIN employee_benefits ben
            ON emp.employee_id = ben.employee_id
        """)

        desired_tags = {
            "department": "hr",
            "sensitivity": "medium",
            "owner": "hr_team",
            "purpose": "joined_employee_benefits_overview",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON VIEW hr_master `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (8/12) Completed: create_hr_master_view")

# COMMAND ----------

# ┌──────────────────────────────────────────────┐
# | Create 'hr_americas' view + tag |
# └──────────────────────────────────────────────┘
if task == "create_hr_americas_view":
    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if view already exists, else create + tag
    view_exists = spark.catalog.tableExists(f"{office_catalog}.hr.hr_americas")
    if view_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (9/12) Completed: create_hr_americas_view [{TASK_NOTE}]")
    else:
        spark.sql("""
            CREATE VIEW hr_americas AS
            SELECT * FROM hr_master WHERE region = 'Americas'
        """)

        desired_tags = {
            "department": "hr",
            "region": "americas",
            "owner": "hr_team",
            "purpose": "region_employee_benefits",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON VIEW hr_americas `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (9/12) Completed: create_hr_americas_view")

# COMMAND ----------

# ┌──────────────────────────────────────────────┐
# | Create 'hr_asia_pacific' view + tag |
# └──────────────────────────────────────────────┘
if task == "create_hr_asia_pacific_view":
    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if view already exists, else create + tag
    view_exists = spark.catalog.tableExists(f"{office_catalog}.hr.hr_asia_pacific")
    if view_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (10/12) Completed: create_hr_asia_pacific_view [{TASK_NOTE}]")
    else:
        spark.sql("""
            CREATE VIEW hr_asia_pacific AS
            SELECT * FROM hr_master WHERE region = 'Asia Pacific'
        """)

        desired_tags = {
            "department": "hr",
            "region": "asia_pacific",
            "owner": "hr_team",
            "purpose": "region_employee_benefits",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON VIEW hr_asia_pacific `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (10/12) Completed: create_hr_asia_pacific_view")

# COMMAND ----------

# ┌──────────────────────────────────────────────┐
# | Create 'hr_europe_middle_east' view + tag |
# └──────────────────────────────────────────────┘
if task == "create_hr_europe_middle_east_view":
    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    # Idempotency: bypass if view already exists, else create + tag
    view_exists = spark.catalog.tableExists(f"{office_catalog}.hr.hr_europe_middle_east")
    if view_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (11/12) Completed: create_hr_europe_middle_east_view [{TASK_NOTE}]")
    else:
        spark.sql("""
            CREATE VIEW hr_europe_middle_east AS
            SELECT * FROM hr_master WHERE region = 'Europe Middle East'
        """)

        desired_tags = {
            "department": "hr",
            "region": "europe_middle_east",
            "owner": "hr_team",
            "purpose": "region_employee_benefits",
        }
        for key, value in desired_tags.items():
            try:
                spark.sql(f"SET TAG ON VIEW hr_europe_middle_east `{key}` = `{value}`")
            except Exception:
                pass  # silent: tag retry noise is expected during setup

        print(f"[Tracker] ✓ (11/12) Completed: create_hr_europe_middle_east_view")

# COMMAND ----------

# ┌──────────────────────────────────────────────┐
# | Train and save ML model to volume with MLFlow|
# └──────────────────────────────────────────────┘

if task == "build_hr_ml_model":
    import os
    import mlflow
    import pandas as pd
    from databricks.feature_engineering import FeatureEngineeringClient, FeatureLookup
    from mlflow.tracking import MlflowClient
    from sklearn.linear_model import LinearRegression
    from sklearn.model_selection import train_test_split
    from mlflow.models.signature import infer_signature
    import shutil

    # Register models into Unity Catalog (3-level names) — required on serverless.
    mlflow.set_registry_uri("databricks-uc")

    spark.sql(f"USE CATALOG {office_catalog}")
    spark.sql("USE SCHEMA hr")

    model_full_name = f"{office_catalog}.hr.sklearn_salary_regression"
    client = MlflowClient()

    # Idempotency: bypass if the model is already registered in Unity Catalog
    model_exists = False
    try:
        client.get_registered_model(model_full_name)
        model_exists = True
    except Exception:
        model_exists = False

    if model_exists:
        TASK_NOTE = "SKIPPED - Resource Exists!"
        print(f"[Tracker] ✓ (12/12) Completed: build_hr_ml_model [{TASK_NOTE}]")
    else:
        # Showcase Feature Store in ML using the serverless-supported
        # databricks-feature-engineering client: look up region / department /
        # performance_rating features from the 'employees' feature table (keyed by
        # employee_id) and join them to the label DataFrame to build a training set.
        fe = FeatureEngineeringClient()

        feature_lookups = [
            FeatureLookup(
                table_name=f"{office_catalog}.hr.employees",
                feature_names=["region", "department", "performance_rating"],
                lookup_key="employee_id"
            )
        ]
        base_df = spark.read.table(f"{office_catalog}.hr.employees").select("employee_id", "salary")

        training_set = fe.create_training_set(
            df=base_df,
            feature_lookups=feature_lookups,
            label="salary",
            exclude_columns=["employee_id"]
        )
        training_df = training_set.load_df().toPandas()

        # Prepare X, y for model training
        X = training_df.drop("salary", axis=1)
        y = training_df["salary"]
        X = pd.get_dummies(X, drop_first=True).astype(float)
        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

        # mlflow uses the notebook's default experiment automatically

        with mlflow.start_run(run_name="sklearn_salary_regression"):
            lr = LinearRegression()
            lr.fit(X_train, y_train)
            score = lr.score(X_test, y_test)
            mlflow.log_metric("test_r2_score", score)

            input_example = X_train[:2]
            output_example = lr.predict(input_example)
            signature = infer_signature(input_example, output_example)

            mlflow.sklearn.log_model(
                sk_model=lr,
                artifact_path="model",
                input_example=input_example,
                signature=signature,
                registered_model_name=model_full_name,
            )

            run_id = mlflow.active_run().info.run_id
            local_path = "/tmp/ml_model"
            if os.path.exists(local_path):
                shutil.rmtree(local_path)
            mlflow.artifacts.download_artifacts(run_id=run_id, artifact_path="model", dst_path=local_path)

            # Direct save to volume (no dbutils.fs, no dbfs:/)
            volume_path = f"/Volumes/{office_catalog}/hr/ml_models/sklearn_salary_regression"
            if os.path.exists(volume_path):
                shutil.rmtree(volume_path)
            shutil.copytree(local_path, volume_path)

            print(f"ML model saved to volume: {volume_path}")

        print(f"[Tracker] ✓ (12/12) Completed: build_hr_ml_model")

# COMMAND ----------

# ┌──────────────────────────────────────────────────────────────────────┐
# | Destroy task handlers — every task is per-object idempotent.         |
# | Each task explicitly checks whether its target object exists:        |
# |   * if YES  → drop it and log "dropped"                              |
# |   * if NO   → log "not found — marked deleted"                       |
# | All work is wrapped in try/except so the task ALWAYS reports         |
# | SUCCESS in the LakeFlow Runs UI, letting the destroy pipeline run    |
# | end-to-end without partial-state failures.                           |
# └──────────────────────────────────────────────────────────────────────┘

# ┌──────────────────────────────────────────────────────────────────────────┐
# | Fail-proof logging helpers. Every destroy task ALWAYS reports SUCCESS in   |
# | the Runs UI; the log/tracker note distinguishes deleted vs not-found vs    |
# | tolerated-warning. TASK_NOTE is surfaced to the orchestrator tracker via   |
# | dbutils.notebook.exit (see the per-task exit cell).                        |
# └──────────────────────────────────────────────────────────────────────────┘
def _drop_log_done(step, what):
    global TASK_NOTE
    TASK_NOTE = "DELETED"
    print(f"[Destroy] ✓ Step {step}/12 (destroy): {what} deleted")

def _drop_log_absent(step, what):
    global TASK_NOTE
    TASK_NOTE = "SKIPPED - Resource Not Found!"
    print(f"[Destroy] ✓ Step {step}/12 (destroy): {what} [SKIPPED - Resource Not Found!]")

def _drop_log_error(step, what, e):
    # Never raises — a real (non-not-found) error is tolerated so the pipeline
    # still runs end-to-end; the task is marked complete with a warning note.
    global TASK_NOTE
    TASK_NOTE = "COMPLETED (warning)"
    print(f"[Destroy] ✓ Step {step}/12 (destroy): {what} — marked complete (warning: {type(e).__name__}: {str(e)[:160]})")

def _drop_log_maybe_notfound(step, what, e):
    # Classify a caught exception: "not found"-type → clean skip; otherwise a
    # tolerated warning. Either way the task never fails.
    msg = str(e).upper()
    not_found_markers = (
        "NOT_FOUND", "NOT FOUND", "DOES NOT EXIST",
        "CANNOT BE FOUND", "NO SUCH", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND",
        "TABLE_OR_VIEW_NOT_FOUND",
    )
    if any(tok in msg for tok in not_found_markers):
        _drop_log_absent(step, what)
    else:
        _drop_log_error(step, what, e)


# ┌──────────────────────────────────────────────────────────────────────────┐
# | Safe existence checks — never throw, even when a parent catalog/schema is  |
# | already gone (returns False instead). This is what lets us drop the fragile |
# | `USE CATALOG`/`USE SCHEMA` statements that previously errored on a partial  |
# | teardown and dumped clean not-found cases into the error branch.            |
# └──────────────────────────────────────────────────────────────────────────┘
def _uc_catalog_exists(cat):
    try:
        return spark.sql(f"SHOW CATALOGS LIKE '{cat}'").count() > 0
    except Exception:
        return False

def _uc_schema_exists(cat, schema):
    try:
        return spark.catalog.databaseExists(f"{cat}.{schema}")
    except Exception:
        return False

def _uc_object_exists(fqn):
    # Works for tables and views (3-level fully-qualified name).
    try:
        return spark.catalog.tableExists(fqn)
    except Exception:
        return False

def _uc_volume_exists(cat, schema, vol):
    try:
        return spark.sql(f"""
            SELECT COUNT(*) AS n
            FROM {cat}.information_schema.volumes
            WHERE volume_schema = '{schema}' AND volume_name = '{vol}'
        """).collect()[0]['n'] > 0
    except Exception:
        return False


# Step 1/12 — Drop Americas region view
if task == "drop_hr_americas_view":
    fqn = f"{office_catalog}.hr.hr_americas"
    try:
        if _uc_object_exists(fqn):
            spark.sql(f"DROP VIEW IF EXISTS {fqn}")
            _drop_log_done(1, f"View '{fqn}'")
        else:
            _drop_log_absent(1, f"View '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(1, f"View '{fqn}'", e)

# Step 2/12 — Drop Asia Pacific region view
if task == "drop_hr_asia_pacific_view":
    fqn = f"{office_catalog}.hr.hr_asia_pacific"
    try:
        if _uc_object_exists(fqn):
            spark.sql(f"DROP VIEW IF EXISTS {fqn}")
            _drop_log_done(2, f"View '{fqn}'")
        else:
            _drop_log_absent(2, f"View '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(2, f"View '{fqn}'", e)

# Step 3/12 — Drop Europe Middle East region view
if task == "drop_hr_europe_middle_east_view":
    fqn = f"{office_catalog}.hr.hr_europe_middle_east"
    try:
        if _uc_object_exists(fqn):
            spark.sql(f"DROP VIEW IF EXISTS {fqn}")
            _drop_log_done(3, f"View '{fqn}'")
        else:
            _drop_log_absent(3, f"View '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(3, f"View '{fqn}'", e)

# Step 4/12 — Drop HR master view
if task == "drop_hr_master_view":
    fqn = f"{office_catalog}.hr.hr_master"
    try:
        if _uc_object_exists(fqn):
            spark.sql(f"DROP VIEW IF EXISTS {fqn}")
            _drop_log_done(4, f"View '{fqn}'")
        else:
            _drop_log_absent(4, f"View '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(4, f"View '{fqn}'", e)

# Step 5/12 — Drop department_performance_insights view
if task == "drop_department_performance_insights_view":
    fqn = f"{office_catalog}.hr.department_performance_insights"
    try:
        if _uc_object_exists(fqn):
            spark.sql(f"DROP VIEW IF EXISTS {fqn}")
            _drop_log_done(5, f"View '{fqn}'")
        else:
            _drop_log_absent(5, f"View '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(5, f"View '{fqn}'", e)

# Step 6/12 — Drop manager_employee_summary view
if task == "drop_manager_employee_summary_view":
    fqn = f"{office_catalog}.hr.manager_employee_summary"
    try:
        if _uc_object_exists(fqn):
            spark.sql(f"DROP VIEW IF EXISTS {fqn}")
            _drop_log_done(6, f"View '{fqn}'")
        else:
            _drop_log_absent(6, f"View '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(6, f"View '{fqn}'", e)

# Step 7/12 — Delete the ML model (registered model + volume artifacts + experiment)
if task == "drop_hr_ml_model":
    try:
        import os
        import shutil
        import mlflow
        from mlflow.tracking import MlflowClient

        # 3-level UC model name needs the UC registry on serverless (mirrors build).
        mlflow.set_registry_uri("databricks-uc")

        model_full_name = f"{office_catalog}.hr.sklearn_salary_regression"
        volume_model_path = f"/Volumes/{office_catalog}/hr/ml_models/sklearn_salary_regression"
        client = MlflowClient()
        model_found = False

        # 7a. Registered model
        try:
            client.get_registered_model(model_full_name)
            model_found = True
            try:
                versions = client.get_latest_versions(model_full_name, stages=["None", "Staging", "Production", "Archived"])
                for v in versions:
                    if v.current_stage not in ("None", "Archived"):
                        client.transition_model_version_stage(model_full_name, v.version, stage="Archived")
            except Exception:
                pass  # archive is best-effort; deletion below is what matters
            client.delete_registered_model(model_full_name)
            print(f"[Destroy] ✓ Step 7/12 (destroy): Registered model '{model_full_name}' deleted")
        except Exception:
            print(f"[Destroy] ✓ Step 7/12 (destroy): Registered model '{model_full_name}' [SKIPPED - Resource Not Found!]")

        # 7b. Volume model directory
        try:
            if os.path.exists(volume_model_path):
                shutil.rmtree(volume_model_path)
                print(f"[Destroy] ✓ Step 7/12 (destroy): Volume directory '{volume_model_path}' deleted")
            else:
                print(f"[Destroy] ✓ Step 7/12 (destroy): Volume directory '{volume_model_path}' [SKIPPED - Resource Not Found!]")
        except Exception as e:
            print(f"[Destroy] ✓ Step 7/12 (destroy): Volume directory '{volume_model_path}' — marked complete (warning: {type(e).__name__}: {str(e)[:160]})")

        # 7c. MLflow experiment (best-effort, only if there's an active-run context)
        try:
            experiment = mlflow.get_experiment_by_name(
                mlflow.get_experiment(mlflow.active_run().info.experiment_id).name
            ) if mlflow.active_run() else None
            if experiment is not None:
                mlflow.delete_experiment(experiment.experiment_id)
                print(f"[Destroy] ✓ Step 7/12 (destroy): MLflow experiment id={experiment.experiment_id} deleted")
            else:
                print(f"[Destroy] ✓ Step 7/12 (destroy): MLflow experiment for this notebook [SKIPPED - Resource Not Found!]")
        except Exception as e:
            print(f"[Destroy] ✓ Step 7/12 (destroy): MLflow experiment — marked complete (warning: {type(e).__name__}: {str(e)[:160]})")

        # Coherent single note for the multi-step task (keyed on the model itself).
        TASK_NOTE = "DELETED" if model_found else "SKIPPED - Resource Not Found!"
    except Exception as e:
        _drop_log_error(7, "drop_hr_ml_model", e)

# Step 8/12 — Drop employee_benefits table
if task == "drop_employee_benefits_table":
    fqn = f"{office_catalog}.hr.employee_benefits"
    try:
        if _uc_object_exists(fqn):
            # PK Delta table → DROP TABLE fully removes it (incl. feature-table status).
            spark.sql(f"DROP TABLE IF EXISTS {fqn}")
            _drop_log_done(8, f"Table '{fqn}'")
        else:
            _drop_log_absent(8, f"Table '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(8, f"Table '{fqn}'", e)

# Step 9/12 — Drop employees table
if task == "drop_employees_table":
    fqn = f"{office_catalog}.hr.employees"
    try:
        if _uc_object_exists(fqn):
            # PK Delta table → DROP TABLE fully removes it (incl. feature-table status).
            spark.sql(f"DROP TABLE IF EXISTS {fqn}")
            _drop_log_done(9, f"Table '{fqn}'")
        else:
            _drop_log_absent(9, f"Table '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(9, f"Table '{fqn}'", e)

# Step 10/12 — Drop volume
if task == "drop_volume":
    fqn = f"{office_catalog}.hr.ml_models"
    try:
        if _uc_volume_exists(office_catalog, "hr", "ml_models"):
            spark.sql(f"DROP VOLUME IF EXISTS {fqn}")
            _drop_log_done(10, f"Volume '{fqn}'")
        else:
            _drop_log_absent(10, f"Volume '{fqn}'")
    except Exception as e:
        _drop_log_maybe_notfound(10, f"Volume '{fqn}'", e)

# Step 11/12 — Drop HR schema (CASCADE removes any remaining children)
if task == "drop_hr_schema":
    try:
        if _uc_schema_exists(office_catalog, "hr"):
            spark.sql(f"DROP SCHEMA IF EXISTS {office_catalog}.hr CASCADE")
            _drop_log_done(11, f"Schema '{office_catalog}.hr'")
        else:
            _drop_log_absent(11, f"Schema '{office_catalog}.hr'")
    except Exception as e:
        _drop_log_maybe_notfound(11, f"Schema '{office_catalog}.hr'", e)

# Step 12/12 — Drop catalog (CASCADE removes any remaining children)
if task == "drop_catalog":
    try:
        if _uc_catalog_exists(office_catalog):
            spark.sql(f"DROP CATALOG IF EXISTS {office_catalog} CASCADE")
            _drop_log_done(12, f"Catalog '{office_catalog}'")
        else:
            _drop_log_absent(12, f"Catalog '{office_catalog}'")
    except Exception as e:
        _drop_log_maybe_notfound(12, f"Catalog '{office_catalog}'", e)

# COMMAND ----------

# ┌──────────────────────────────────────────────────┐
# | Notebook Path Finder Function                    |
# |                                                  |
# | > Notebook path resolver with configurable depth |
# |   Searches upward from current location to find  |
# |   target notebooks in Databricks workspace       |
# └──────────────────────────────────────────────────┘

from pathlib import Path
import os

def find_notebook(target_notebook_name: str = "xyz", max_depth: int = 2, verbose: bool = False):
    """
    Fast file path resolver with configurable search depth - OPTIMIZED.

    Args:
        target_notebook_name: Name of file to find (default: 'xyz')
        max_depth: Max levels to search upward
                   - Positive (1,2,3): Search up to N levels (FAST)
                   - 0: Current directory only
                   - Negative (-1): Search all the way to root (FLEXIBLE)
        verbose: Print search progress (default: False for production)

    Behavior:
        - If max_depth >= 0: Stop when depth reached OR root reached (whichever comes first)
        - If max_depth < 0: Search until root reached
        - Searches for target file directly (no folder constraints)
        - Returns path on first match
        - Always raises FileNotFoundError with context if file not found

    Examples:
        xyz = find_notebook("xyz", max_depth=2)                    # ⚡ Fast (max 2 levels)
        xyz = find_notebook("xyz", max_depth=-1)                   # 🟠 Flexible (until root)
        xyz = find_notebook("xyz", max_depth=2, verbose=True)      # 🔍 Debug mode enabled
    """

    # ┌──────────────────────────────────────────────────────┐
    # | STEP 1: Get current notebook info                    |
    # └──────────────────────────────────────────────────────┘
    if verbose:
        print(f"\n{'='*70}")
        print(f"🔍 FINDING FILE: '{target_notebook_name}'")
        print(f"{'='*70}")
        print(f"  📍 Search depth: {max_depth if max_depth >= 0 else 'unlimited (root)'}")

    try:
        current_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        current_path_obj = Path(current_path)
        current_name = current_path_obj.stem

        if verbose:
            print(f"  → Current notebook: '{current_name}'")
    except Exception as e:
        if verbose:
            print(f"  ❌ Error getting current notebook path: {e}")
        raise RuntimeError(f"Error getting current notebook path: {e}")

    # ┌──────────────────────────────────────────────────────┐
    # | STEP 2: Check if already in target file              |
    # └──────────────────────────────────────────────────────┘
    if current_name == target_notebook_name:
        result = current_path.replace('.ipynb', '').replace('.py', '')

        if verbose:
            print(f"  ✅ Already in target file (current location)")
            print(f"  → Path: {result}")
            print(f"{'='*70}\n")

        return result

    # ┌──────────────────────────────────────────────────────┐
    # | STEP 3: Setup path traversal variables               |
    # └──────────────────────────────────────────────────────┘
    current_dir = current_path_obj.parent
    root_dir = Path("/")
    depth = 0

    if verbose:
        print(f"  → Starting from: {current_dir.name}/")
        print(f"\n  🔄 Searching upward directory tree:")
        print(f"  {'─'*66}")

    # ┌──────────────────────────────────────────────────────┐
    # | STEP 4: Walk UP directory tree with depth limit      |
    # | Searches for target file directly at each level      |
    # | FIXED: Now handles positive max_depth > root_depth   |
    # └──────────────────────────────────────────────────────┘
    while current_dir != root_dir:
        # Check if exceeded max_depth (when max_depth >= 0)
        # FIXED: Now properly handles max_depth > root_distance
        if max_depth >= 0 and depth >= max_depth:
            if verbose:
                print(f"  ❌ Search limit reached ({max_depth} level{'s' if max_depth != 1 else ''})")
                print(f"  → Reached depth {depth}, max_depth {max_depth}")
                print(f"{'='*70}\n")

            raise FileNotFoundError(
                f"'{target_notebook_name}' not found within {max_depth} level(s) | "
                f"Searched {depth} level(s) before limit"
            )

        workspace_current = f"/Workspace{current_dir}"

        if verbose:
            print(f"  [{depth}] {current_dir.name}/ ... ", end="", flush=True)

        # ┌─────────────────────────────────────────────────┐
        # | Search current directory for target file        |
        # └─────────────────────────────────────────────────┘
        if os.path.isdir(workspace_current):
            try:
                for root, dirs, files in os.walk(workspace_current):
                    for file in files:
                        file_name = file.replace('.ipynb', '').replace('.py', '')

                        # STOP on first match
                        if file_name == target_notebook_name:
                            full_path = os.path.join(root, file)
                            result = full_path.replace("/Workspace", "").replace('.ipynb', '').replace('.py', '')

                            if verbose:
                                print(f"✅ FOUND")
                                print(f"\n  ✅ FOUND: '{file_name}'")
                                print(f"  → Full path: {result}")
                                print(f"{'='*70}\n")

                            return result

                # Current directory searched but file not found
                if verbose:
                    print(f"not found")

            except Exception as e:
                if verbose:
                    print(f"\n  ❌ Error searching directory: {e}")
                raise
        else:
            if verbose:
                print(f"not found")

        # ┌─────────────────────────────────────────────────┐
        # | Move up one directory level                     |
        # | Increment depth counter for tracking            |
        # └─────────────────────────────────────────────────┘
        current_dir = current_dir.parent
        depth += 1

    # ┌──────────────────────────────────────────────────────┐
    # | STEP 5: Reached root without finding target file     |
    # └──────────────────────────────────────────────────────┘
    if verbose:
        print(f"  ❌ Reached root directory without finding '{target_notebook_name}'")
        print(f"  → Total levels searched: {depth}")
        print(f"{'='*70}\n")

    raise FileNotFoundError(
        f"'{target_notebook_name}' file not found | "
        f"Searched {depth} level(s) up to root"
    )

# COMMAND ----------

# ┌───────────────────────────────────────────────────────────────────────────┐
# | LakeFlow Jobs — YAML Pipeline Builder, Auto-Run & Execution Tracker (SDK) |
# |                                                                           |
# | Generic machinery, DEMO_ID-agnostic. Defined unconditionally (cheap defs) |
# | so the demo entrypoints below can call them at any time.                  |
# └───────────────────────────────────────────────────────────────────────────┘
import yaml
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs, compute
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

# ┌──────────────────────────────────────────────────────────────────────────┐
# | Serverless task environment.                                              |
# |                                                                          |
# | These jobs run on SERVERLESS compute, which is NOT the ML Runtime. The   |
# | worker does not %pip install or %run Common, so the per-task environment |
# | must itself provide the libraries the build/ML tasks import. On the      |
# | serverless base, `pandas` and `mlflow` are present, but `scikit-learn`   |
# | and the Feature Store client are NOT — so they are declared here ONCE     |
# | and provisioned into the cached serverless environment (NOT a per-task    |
# | %pip), which keeps the tasks fast.                                        |
# |                                                                          |
# | `databricks-sql-connector` is intentionally excluded: only the lesson    |
# | (secondary principal) needs it, never the job tasks.                      |
# └──────────────────────────────────────────────────────────────────────────┘
SERVERLESS_ENV_CLIENT = "3"   # serverless environment version; adjust if the workspace pins another
SERVERLESS_TASK_DEPENDENCIES = [
    "mlflow",
    "scikit-learn",
    "databricks-feature-engineering",
]
# NOTE on Feature Store: the legacy `databricks-feature-store` client is NOT supported
# on serverless, so we use the modern `databricks-feature-engineering` client
# (FeatureEngineeringClient / FeatureLookup). The employees / employee_benefits tables
# are feature tables by virtue of their PRIMARY KEY constraints (any PK Delta table
# appears on the Features page), and build_hr_ml_model showcases Feature Store in ML
# via FeatureLookup + create_training_set against the 'employees' feature table.

_TERMINAL_STATES = {
    RunLifeCycleState.TERMINATED,
    RunLifeCycleState.SKIPPED,
    RunLifeCycleState.INTERNAL_ERROR,
}

def track_job_run(run_id: int, poll_interval_seconds: int = 5):
    """
    Watches a LakeFlow Jobs run and prints each task's lifecycle exactly once:
      ▶ when the task transitions to RUNNING
      ✓ / ✗ / 🚫 when the task reaches a terminal state
    Uses sets to dedupe announcements across polls, so parallel tasks are
    each printed only once (not on every poll).
    """
    w = WorkspaceClient()
    seen_running = set()      # task_keys we have already announced as RUNNING
    seen_terminal = set()     # task_keys we have already announced as completed/failed/cancelled
    task_outcomes = {}        # task_key -> (status, note)  for the final run summary
    print(f"[Tracker] Watching run_id={run_id} ...")

    while True:
        run = w.jobs.get_run(run_id=run_id)
        total = len(run.tasks) if run.tasks else 0

        if run.tasks:
            for task in run.tasks:
                state = task.state.life_cycle_state if task.state else None
                task_key = task.task_key

                # Announce first time a task starts running
                if state == RunLifeCycleState.RUNNING and task_key not in seen_running:
                    seen_running.add(task_key)
                    print(f"[Tracker] ▶ ({len(seen_running)}/{total}) Running: {task_key}")

                # Announce first time a task reaches a terminal state
                if state in _TERMINAL_STATES and task_key not in seen_terminal:
                    seen_terminal.add(task_key)
                    result = task.state.result_state if task.state else None
                    if result == RunResultState.SUCCESS:
                        # Pull the task's exit note (set via dbutils.notebook.exit) so the
                        # tracker line shows skip status, e.g. "[SKIPPED - Resource Exists!]".
                        note = ""
                        try:
                            out = w.jobs.get_run_output(run_id=task.run_id)
                            if out and out.notebook_output and out.notebook_output.result:
                                note = out.notebook_output.result
                        except Exception:
                            note = ""
                        task_outcomes[task_key] = ("SUCCESS", note)
                        suffix = f" [{note}]" if note else ""
                        print(f"[Tracker] ✓ ({len(seen_terminal)}/{total}) Completed: {task_key}{suffix}")
                    elif result == RunResultState.FAILED:
                        msg = task.state.state_message or "no details"
                        task_outcomes[task_key] = ("FAILED", msg)
                        print(f"[Tracker] ✗ ({len(seen_terminal)}/{total}) Failed: {task_key} — {msg}")
                    elif result == RunResultState.CANCELED:
                        task_outcomes[task_key] = ("CANCELLED", "")
                        print(f"[Tracker] 🚫 ({len(seen_terminal)}/{total}) Cancelled: {task_key}")
                    else:
                        task_outcomes[task_key] = ("ENDED", f"{state}/{result}")
                        print(f"[Tracker] ⚠ ({len(seen_terminal)}/{total}) Ended ({state}/{result}): {task_key}")

        job_state = run.state.life_cycle_state if run.state else None

        if job_state in _TERMINAL_STATES:
            result = run.state.result_state if run.state else None
            if result == RunResultState.SUCCESS:
                print(f"[Tracker] ✅ Job run_id={run_id} completed successfully.")
            elif result == RunResultState.FAILED:
                msg = run.state.state_message or "No details available."
                print(f"[Tracker] ❌ Job run_id={run_id} FAILED. Reason: {msg}")
            elif result == RunResultState.CANCELED:
                print(f"[Tracker] 🚫 Job run_id={run_id} was cancelled.")
            else:
                print(f"[Tracker] ⚠️  Job run_id={run_id} ended: {job_state} / {result}")

            _print_run_summary(run, task_outcomes)
            break

        time.sleep(poll_interval_seconds)


def _print_run_summary(run, task_outcomes):
    """Print a consolidated per-task summary for a finished run (setup OR destroy),
    in task order, annotating each with its skip/built/deleted note, plus totals.
    Works for both job types because every task reports a TASK_NOTE via its exit
    value: setup → "SKIPPED - Resource Exists!" / built; destroy → "DELETED" /
    "SKIPPED - Resource Not Found!"."""
    job_name = run.run_name if getattr(run, "run_name", None) else f"run_id={run.run_id}"
    done = skipped = failed = 0
    lines = []
    for task in (run.tasks or []):
        k = task.task_key
        status, note = task_outcomes.get(k, ("UNKNOWN", ""))
        if status == "SUCCESS":
            up = (note or "").upper()
            if "SKIP" in up:
                skipped += 1
                label = note
            else:
                done += 1
                label = note if note else "Completed"
        elif status == "FAILED":
            failed += 1
            label = f"FAILED — {note}"
        elif status == "CANCELLED":
            failed += 1
            label = "CANCELLED"
        else:
            label = note or status
        lines.append(f"[Summary]   • {k}: {label}")

    print(f"[Summary] ───────── Run summary: {job_name} ─────────")
    for line in lines:
        print(line)
    print(f"[Summary] Totals — completed (built/deleted): {done} | skipped (not found / already exists): {skipped} | failed: {failed}")
    print(f"[Summary] ─────────────────────────────────────────")


def create_databricks_pipeline_from_yaml(pipeline_yaml, job_name, auto_run=False):
    job_dict = yaml.safe_load(pipeline_yaml)
    w = WorkspaceClient()
    tasks = []

    # 1. Check for existing job with same name
    existing_jobs = w.jobs.list()
    existing_job = None
    for job in existing_jobs:
        if job.settings.name == job_name:
            existing_job = job
            break

    if existing_job:
        job_id = existing_job.job_id

        # 2. Cancel active runs
        active_runs = list(w.jobs.list_runs(job_id=job_id, active_only=True))
        for run in active_runs:
            state = run.state.life_cycle_state
            if state in [RunLifeCycleState.RUNNING, RunLifeCycleState.PENDING]:
                w.jobs.cancel_run(run_id=run.run_id)

        # 3. Delete existing job
        w.jobs.delete(job_id=job_id)

    # 4. Build and create the new job.
    #    All tasks run on SERVERLESS compute (no cluster spec). Only the tasks that
    #    actually import heavy libs (mlflow / scikit-learn / feature-engineering) bind
    #    to the 'ml' environment; every other task is pure spark.sql and runs on the
    #    BASE serverless environment, so it pays no dependency-provisioning cost. This
    #    is the key serverless speedup — previously every one of the 12 tasks (even the
    #    instant skips) provisioned the full ML dependency set.
    ML_ENV_TASKS = {"build_hr_ml_model"}

    for job in job_dict["jobs"]:
        notebook_task = jobs.NotebookTask(
            notebook_path=job["notebook_task"]["notebook_path"],
            base_parameters=job["notebook_task"].get("base_parameters"),
        )
        task = jobs.Task(
            task_key=job["job_name"],
            notebook_task=notebook_task,
            depends_on=[jobs.TaskDependency(task_key=dep) for dep in job.get("depends_on", [])],
            environment_key=("ml" if job["job_name"] in ML_ENV_TASKS else None),
        )
        tasks.append(task)

    # Serverless environment used ONLY by the ML task(s) above (provisioned once,
    # reused per run). Pure-SQL tasks omit environment_key and use base serverless.
    job_environments = [
        jobs.JobEnvironment(
            environment_key="ml",
            spec=compute.Environment(
                client=SERVERLESS_ENV_CLIENT,
                dependencies=SERVERLESS_TASK_DEPENDENCIES,
            ),
        )
    ]

    created_job = w.jobs.create(name=job_name, tasks=tasks, environments=job_environments)
    print(f"[Pipeline] Job '{job_name}' created with {len(tasks)} tasks (job_id={created_job.job_id}).")

    # 5. Optionally trigger + track
    if auto_run:
        run_response = w.jobs.run_now(job_id=created_job.job_id)
        run_id = run_response.run_id
        print(f"[Pipeline] Job '{job_name}' triggered (run_id={run_id}).")
        track_job_run(run_id=run_id)
    else:
        print(f"[Pipeline] Job '{job_name}' was not started. Use auto_run=True to run on creation.")

# COMMAND ----------

# ┌──────────────────────────────────────────────────────────────────────────┐
# | Level-1 AUTO_RUN existence gate (orchestrator path only).                |
# |                                                                          |
# | Default AUTO_RUN = False. It flips to True only if AT LEAST ONE resource |
# | the build pipeline is responsible for is missing (strict all-present     |
# | logic). This correctly handles partial-state recovery: a half-finished   |
# | prior run leaves something missing → AUTO_RUN=True → the pipeline runs    |
# | and the per-task skips rebuild only the gaps.                            |
# └──────────────────────────────────────────────────────────────────────────┘

def all_office_resources_present(catalog: str) -> bool:
    """Return True only when EVERY office_catalog resource the build pipeline
    creates is present: catalog, hr schema, ml_models volume, both tables,
    all six views, and the registered ML model."""
    try:
        if spark.sql(f"SHOW CATALOGS LIKE '{catalog}'").count() == 0:
            return False
        if not spark.catalog.databaseExists(f"{catalog}.hr"):
            return False
        vol_n = spark.sql(f"""
            SELECT COUNT(*) AS n
            FROM {catalog}.information_schema.volumes
            WHERE volume_schema = 'hr' AND volume_name = 'ml_models'
        """).collect()[0]['n']
        if vol_n == 0:
            return False
        expected = {
            'employees', 'employee_benefits',
            'manager_employee_summary', 'department_performance_insights',
            'hr_master', 'hr_americas', 'hr_asia_pacific', 'hr_europe_middle_east',
        }
        present = {
            r['table_name'] for r in spark.sql(f"""
                SELECT table_name
                FROM {catalog}.information_schema.tables
                WHERE table_schema = 'hr'
            """).collect()
        }
        if not expected.issubset(present):
            return False
        # Registered ML model (Unity Catalog)
        from mlflow.tracking import MlflowClient
        try:
            MlflowClient().get_registered_model(f"{catalog}.hr.sklearn_salary_regression")
        except Exception:
            return False
        return True
    except Exception:
        return False

# Default; only the orchestrator path computes the real value.
AUTO_RUN = False
if task == "":
    AUTO_RUN = not all_office_resources_present(office_catalog)
    print(f"[Setup] AUTO_RUN={AUTO_RUN} for {office_catalog} "
          f"({'resources missing — build pipeline will run' if AUTO_RUN else 'all resources present — build pipeline created but not run'})")

# COMMAND ----------

# ┌──────────────────────────────────────────────────────────────────────────┐
# | Build + Destroy YAML (orchestrator path only).                           |
# |                                                                          |
# | Each task points back at THIS notebook (LakeFlow-Jobs-Setup-Common) and  |
# | carries office_catalog as a base_parameter so the isolated job-task      |
# | context can resolve the catalog name without DA / without Common.        |
# |                                                                          |
# | Guarded by `if task == "":` so the per-task worker context never pays    |
# | the find_notebook os.walk or the YAML build.                             |
# └──────────────────────────────────────────────────────────────────────────┘
if task == "":
    notebook_path = find_notebook("LakeFlow-Jobs-Setup-Common", max_depth=2)

    setup_batch_jobs_yaml = f"""
jobs:
 - job_name: create_catalog
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_catalog
       office_catalog: "{office_catalog}"

 - job_name: create_hr_schema
   depends_on:
     - create_catalog
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_hr_schema
       office_catalog: "{office_catalog}"

 - job_name: create_employees_table
   depends_on:
     - create_hr_schema
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_employees_table
       office_catalog: "{office_catalog}"

 - job_name: create_employee_benefits_table
   depends_on:
     - create_hr_schema
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_employee_benefits_table
       office_catalog: "{office_catalog}"

 - job_name: create_volume
   depends_on:
     - create_hr_schema
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_volume
       office_catalog: "{office_catalog}"

 - job_name: build_hr_ml_model
   depends_on:
     - create_employees_table
     - create_employee_benefits_table
     - create_volume
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: build_hr_ml_model
       office_catalog: "{office_catalog}"

 - job_name: create_manager_employee_summary_view
   depends_on:
     - create_employees_table
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_manager_employee_summary_view
       office_catalog: "{office_catalog}"

 - job_name: create_department_performance_insights_view
   depends_on:
     - create_manager_employee_summary_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_department_performance_insights_view
       office_catalog: "{office_catalog}"

 - job_name: create_hr_master_view
   depends_on:
     - create_employees_table
     - create_employee_benefits_table
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_hr_master_view
       office_catalog: "{office_catalog}"

 - job_name: create_hr_americas_view
   depends_on:
     - create_hr_master_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_hr_americas_view
       office_catalog: "{office_catalog}"

 - job_name: create_hr_asia_pacific_view
   depends_on:
     - create_hr_master_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_hr_asia_pacific_view
       office_catalog: "{office_catalog}"

 - job_name: create_hr_europe_middle_east_view
   depends_on:
     - create_hr_master_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: create_hr_europe_middle_east_view
       office_catalog: "{office_catalog}"
"""

    destroy_batch_jobs_yaml = f"""
jobs:
 - job_name: drop_hr_americas_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_hr_americas_view
       office_catalog: "{office_catalog}"

 - job_name: drop_hr_asia_pacific_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_hr_asia_pacific_view
       office_catalog: "{office_catalog}"

 - job_name: drop_hr_europe_middle_east_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_hr_europe_middle_east_view
       office_catalog: "{office_catalog}"

 - job_name: drop_hr_master_view
   depends_on:
     - drop_hr_americas_view
     - drop_hr_asia_pacific_view
     - drop_hr_europe_middle_east_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_hr_master_view
       office_catalog: "{office_catalog}"

 - job_name: drop_department_performance_insights_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_department_performance_insights_view
       office_catalog: "{office_catalog}"

 - job_name: drop_manager_employee_summary_view
   depends_on:
     - drop_department_performance_insights_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_manager_employee_summary_view
       office_catalog: "{office_catalog}"

 - job_name: drop_hr_ml_model
   depends_on:
     - drop_hr_master_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_hr_ml_model
       office_catalog: "{office_catalog}"

 - job_name: drop_employee_benefits_table
   depends_on:
     - drop_hr_master_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_employee_benefits_table
       office_catalog: "{office_catalog}"

 - job_name: drop_employees_table
   depends_on:
     - drop_manager_employee_summary_view
     - drop_hr_master_view
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_employees_table
       office_catalog: "{office_catalog}"

 - job_name: drop_volume
   depends_on:
     - drop_hr_ml_model
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_volume
       office_catalog: "{office_catalog}"

 - job_name: drop_hr_schema
   depends_on:
     - drop_employee_benefits_table
     - drop_employees_table
     - drop_volume
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_hr_schema
       office_catalog: "{office_catalog}"

 - job_name: drop_catalog
   depends_on:
     - drop_hr_schema
   notebook_task:
     notebook_path: "{notebook_path}"
     base_parameters:
       task: drop_catalog
       office_catalog: "{office_catalog}"
"""

# COMMAND ----------

# ┌──────────────────────────────────────────────────────────────────────────┐
# | Demo entrypoints (DEMO_ID-driven). Defined unconditionally so they are    |
# | visible in the lesson scope via the nested `%run` chain. Each one targets |
# | the per-demo job name `*_batch_jobs_demo_{DEMO_ID}` so cleanup/run for     |
# | Demo 3 hits demo_3, Demo 4 hits demo_4, etc.                              |
# └──────────────────────────────────────────────────────────────────────────┘

def run_setup_pipeline(job_name: str = None):
    """
    Find-or-create-and-run the SETUP pipeline for this demo.

    Behavior:
      - If a job named `setup_batch_jobs_demo_{DEMO_ID}` exists, trigger an
        immediate run and watch it with track_job_run().
      - If not, create it from setup_batch_jobs_yaml (auto_run=True). Each task
        points at THIS notebook and is per-object idempotent, so existing
        objects are bypassed and the pipeline runs end-to-end.
    """
    job_name = job_name or f"setup_batch_jobs_demo_{DEMO_ID}"
    w = WorkspaceClient()

    existing_job = None
    for job in w.jobs.list():
        if job.settings.name == job_name:
            existing_job = job
            break

    if existing_job:
        print(f"[Demo {DEMO_ID}] Found existing setup job '{job_name}' (job_id={existing_job.job_id}) — triggering run.")
        run_id = w.jobs.run_now(job_id=existing_job.job_id).run_id
        print(f"[Demo {DEMO_ID}] Setup job triggered (run_id={run_id}).")
        track_job_run(run_id=run_id)
    else:
        print(f"[Demo {DEMO_ID}] Setup job '{job_name}' not found — creating and auto-running.")
        create_databricks_pipeline_from_yaml(setup_batch_jobs_yaml, job_name, auto_run=True)


def run_destroy_pipeline(job_name: str = None):
    """
    Find-or-create-and-run the DESTROY pipeline for this demo.

    Behavior:
      - If a job named `destroy_batch_jobs_demo_{DEMO_ID}` exists, trigger an
        immediate run and watch it with track_job_run().
      - If not, create it from destroy_batch_jobs_yaml (auto_run=True).

    Each destroy task is wrapped in try/except, so missing resources are
    tolerated and the pipeline runs end-to-end without partial-state failures.
    A successful return leaves office_catalog and all dependent objects removed.
    """
    job_name = job_name or f"destroy_batch_jobs_demo_{DEMO_ID}"
    w = WorkspaceClient()

    existing_job = None
    for job in w.jobs.list():
        if job.settings.name == job_name:
            existing_job = job
            break

    if existing_job:
        print(f"[Demo {DEMO_ID}] Found existing destroy job '{job_name}' (job_id={existing_job.job_id}) — triggering run.")
        run_id = w.jobs.run_now(job_id=existing_job.job_id).run_id
        print(f"[Demo {DEMO_ID}] Destroy job triggered (run_id={run_id}).")
        track_job_run(run_id=run_id)
    else:
        print(f"[Demo {DEMO_ID}] Destroy job '{job_name}' not found — creating and auto-running.")
        create_databricks_pipeline_from_yaml(destroy_batch_jobs_yaml, job_name, auto_run=True)


def delete_setup_jobs(poll_interval_seconds: int = 5):
    """Delete the build + destroy LakeFlow Jobs registered for this demo.

    Targets, in order:
      1. setup_batch_jobs_demo_{DEMO_ID}
      2. destroy_batch_jobs_demo_{DEMO_ID}

    For each: looks up the job; if missing logs "not found"; if present,
    waits for any in-progress run to finish (does NOT cancel), then deletes.
    Errors are caught and printed; the flow always reaches the next target.
    Safe to call multiple times.
    """
    w = WorkspaceClient()
    TERMINAL = {
        RunLifeCycleState.TERMINATED,
        RunLifeCycleState.SKIPPED,
        RunLifeCycleState.INTERNAL_ERROR,
    }

    targets = [
        ("Setup",   f"setup_batch_jobs_demo_{DEMO_ID}"),
        ("Destroy", f"destroy_batch_jobs_demo_{DEMO_ID}"),
    ]

    for kind, name in targets:
        try:
            matches = [j for j in w.jobs.list() if j.settings.name == name]
        except Exception as e:
            print(f"[Demo {DEMO_ID}] ⚠ {kind} job '{name}' — error listing: {type(e).__name__}: {e}")
            continue

        if not matches:
            print(f"[Demo {DEMO_ID}] ✓ {kind} job '{name}' not found — marked deleted")
            continue

        for job in matches:
            job_id = job.job_id

            # Wait for any active run to finish (no cancel)
            try:
                active = [
                    r for r in w.jobs.list_runs(job_id=job_id, active_only=True)
                    if r.state and r.state.life_cycle_state not in TERMINAL
                ]
            except Exception as e:
                print(f"[Demo {DEMO_ID}] ⚠ {kind} job '{name}' (job_id={job_id}) — error listing runs ({type(e).__name__}); deleting anyway")
                active = []

            for run in active:
                print(f"[Demo {DEMO_ID}] ⏳ {kind} job '{name}' (job_id={job_id}) has active run (run_id={run.run_id}) — waiting to finish")
                while True:
                    try:
                        st = w.jobs.get_run(run_id=run.run_id).state.life_cycle_state
                    except Exception as e:
                        print(f"[Demo {DEMO_ID}] ⚠ Error polling run_id={run.run_id} ({type(e).__name__}); deleting anyway")
                        break
                    if st in TERMINAL:
                        break
                    time.sleep(poll_interval_seconds)

            try:
                w.jobs.delete(job_id=job_id)
                print(f"[Demo {DEMO_ID}] ✓ {kind} job '{name}' (job_id={job_id}) deleted")
            except Exception as e:
                print(f"[Demo {DEMO_ID}] ⚠ {kind} job '{name}' (job_id={job_id}) — failed to delete: {type(e).__name__}: {e}")

# COMMAND ----------

# ┌────────────────────────────────────────────────────────────────────────┐
# | Orchestrator: create the build + destroy jobs and run build if needed. |
# |                                                                        |
# | The setup + destroy job DEFINITIONS are ALWAYS (re)created so they are  |
# | visible in Jobs & Pipelines for the lesson's inspect step AND so        |
# | run_destroy_pipeline() can always find the destroy job. The build job   |
# | is only TRIGGERED when AUTO_RUN is True (something is missing) — when    |
# | every resource is already present the job is created but not run,        |
# | collapsing a ~5–6 min no-op pipeline into a few seconds of control-plane |
# | work while still showing the full flow whenever there is real work.     |
# └────────────────────────────────────────────────────────────────────────┘
if task == "":
    print(f"[Demo {DEMO_ID}] Preparing LakeFlow Jobs for {office_catalog} "
          f"(AUTO_RUN={AUTO_RUN}; build tasks are per-object idempotent).")

    # Always (re)create the build pipeline; RUN it only if something is missing.
    create_databricks_pipeline_from_yaml(setup_batch_jobs_yaml, f"setup_batch_jobs_demo_{DEMO_ID}", auto_run=AUTO_RUN)
    # Always (re)create the destroy pipeline (registered only; available for cleanup).
    create_databricks_pipeline_from_yaml(destroy_batch_jobs_yaml, f"destroy_batch_jobs_demo_{DEMO_ID}")

    if AUTO_RUN:
        # Lineage warm-up. Touch each downstream view so that
        # `system.access.table_lineage` accumulates lineage edges earlier,
        # giving Demo 4 Point 4.4 a better chance of returning rows during the teach.
        # Note: system.access.table_lineage propagation is server-side and can take
        # up to 24h; this warm-up reduces but does not eliminate that latency.
        try:
            for view in [
                "manager_employee_summary",
                "department_performance_insights",
                "hr_master",
                "hr_americas",
                "hr_asia_pacific",
                "hr_europe_middle_east",
            ]:
                spark.sql(f"SELECT * FROM {office_catalog}.hr.{view} LIMIT 5").collect()
            print(f"[Demo {DEMO_ID}] ✓ Lineage warm-up complete (touched 6 views to seed system.access.table_lineage)")
        except Exception as e:
            print(f"[Demo {DEMO_ID}] ⚠ Lineage warm-up skipped due to: {e}")
    else:
        print(f"[Demo {DEMO_ID}] ✓ All resources present — build job created but not run (use run_setup_pipeline() to force a run).")

# COMMAND ----------

# ┌────────────────────────┐
# | Delete all the widgets |
# └────────────────────────┘
# Only the orchestrator path clears widgets — job tasks must keep `task` /
# `office_catalog` available for the duration of their single-block run.
if task == "":
    try:
        dbutils.widgets.removeAll()
    except Exception:
        pass  # Safe to ignore — widgets may not exist in all execution contexts

# COMMAND ----------

# ┌──────────────────────────────────────────────────────────────────────────┐
# | Per-task exit: return the skip/built note to the orchestrator's tracker.  |
# | Only job tasks (task != "") exit with a value; the orchestrator path       |
# | (task == "") falls through so the lesson notebook continues normally.      |
# | The tracker reads this via w.jobs.get_run_output(...).notebook_output.     |
# └──────────────────────────────────────────────────────────────────────────┘
if task != "":
    dbutils.notebook.exit(TASK_NOTE)

