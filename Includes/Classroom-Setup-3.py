# Databricks notebook source
# ┌──────────────────────────────────────────────────────────────────────────┐
# | Classroom-Setup-3 — thin shim for Demo 3                                  |
# |                                                                           |
# | 1. `%run ./Classroom-Setup-Common` builds the heavy `DA` object (secondary|
# |    principal, helpers) ONCE for the interactive lesson.                    |
# | 2. DEMO_ID identifies this demo so the worker targets demo_3 job names.    |
# | 3. `%run ./LakeFlow-Jobs-Setup-Common` runs the orchestrator (task == ""):|
# |    it resolves office_catalog from DA, runs the AUTO_RUN existence gate,   |
# |    (re)creates the build + destroy LakeFlow Jobs (each task points back at |
# |    the worker, not at this shim), and runs the build job only when         |
# |    something is missing. It also defines run_setup_pipeline(),             |
# |    run_destroy_pipeline(), and delete_setup_jobs() into the lesson scope.  |
# |                                                                           |
# | The worker does NOT `%pip install` and does NOT `%run Common`, so the 12  |
# | LakeFlow job tasks no longer re-bootstrap the environment — that is where |
# | the runtime savings come from.                                            |
# └──────────────────────────────────────────────────────────────────────────┘

# COMMAND ----------

# MAGIC %run ./Classroom-Setup-Common

# COMMAND ----------

# Identify this demo for the shared worker (drives the *_demo_3 job names).
DEMO_ID = 3

# COMMAND ----------

# MAGIC %run ./LakeFlow-Jobs-Setup-Common

