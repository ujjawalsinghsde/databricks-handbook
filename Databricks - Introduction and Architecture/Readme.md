# **Databricks: Introduction and Architecture**

## **1. What is Databricks?**
Databricks is a cloud-based **Lakehouse platform** built on **Apache Spark**. It brings data engineering, analytics, and machine learning into one place, and runs on AWS, Azure, and GCP.

**Interview answer:**

"Databricks is a unified data and AI platform built on Apache Spark. It lets teams do ETL, analytics, and ML on one platform, with Delta Lake for reliable storage and Unity Catalog for governance."

## **2. Architecture: Control Plane vs Data Plane**
This is the most important architecture question.

| | Control Plane | Data Plane |
| --- | --- | --- |
| Where it runs | Databricks' own cloud account | Your own cloud account |
| What it does | Web UI, notebooks, job scheduler, REST APIs, cluster management, user authentication | Runs clusters and SQL warehouses, reads and writes your data in S3 / ADLS / GCS |
| Your data | Does not process or store your data | Data is processed here and stays in your cloud |

```
You click "Run"  →  Control Plane (instruction)  →  Data Plane (cluster runs the code on your storage)
```

**Interview answer:**

"The control plane is managed by Databricks and handles the UI, scheduling, and cluster management. The data plane is in the customer's cloud account where compute runs and data is processed, so the data never leaves the customer's environment."

**Note:** With **Serverless compute**, the compute runs in a Databricks-managed account instead of yours, but it is still isolated and governed.

## **3. Core Terms at a Glance**

| Term | Simple meaning |
| --- | --- |
| Cluster | Group of cloud VMs that run Spark code (interactive or job clusters) |
| Notebook | Web-based coding environment (Python, SQL, Scala, R) |
| Job | Scheduled or automated run of notebooks and scripts; supports multi-task workflows, retries, and alerts |
| SQL Warehouse | Compute built for SQL and BI tools |
| Git folders (Repos) | Git integration with GitHub, GitLab, Bitbucket |
| DBFS | File system layer over cloud storage (`/dbfs/...`) |
| `dbutils` | Helper utility for files, secrets, widgets, and notebook control |
| Magic commands | Notebook shortcuts such as `%sql`, `%fs`, `%run` |
| Widgets | Input controls that make notebooks parameterized |

**Useful examples:**

```python
dbutils.fs.ls("/databricks-datasets")          # list files
dbutils.widgets.text("env", "dev")             # create a widget
```

```
%sql SELECT * FROM prod_catalog.sales.orders   -- run SQL in a Python notebook
%run ./common_functions                        -- run another notebook
```

**Good to know:** DBFS root and mounts are now considered legacy. For new work, use **Unity Catalog Volumes** for files and Unity Catalog tables for data.

## **4. Key Platform Components**

| Component | One-line purpose |
| --- | --- |
| Delta Lake | Storage layer on Parquet that adds ACID transactions, schema evolution, and time travel |
| Unity Catalog | Central governance for access, metadata, and lineage |
| Jobs / Workflows | Orchestration of multi-step pipelines |
| SQL Warehouses | SQL and BI workloads |
| MLflow | ML experiment tracking and model management |
| Auto Loader | Incremental file ingestion |

## **5. Quick Interview Revision**

| # | Interview Question | One-Line Answer |
| - | --- | --- |
| 1 | What is Databricks? | A unified Lakehouse platform on Apache Spark for ETL, analytics, and ML. |
| 2 | Control plane vs data plane? | Control plane manages UI, jobs, and clusters (Databricks account); data plane runs compute and processes data (your account). |
| 3 | Does Databricks see my data? | The control plane does not process or store it; data is processed in the data plane. |
| 4 | Interactive vs job cluster? | Interactive is for development; job clusters run scheduled workloads and terminate afterwards. |
| 5 | What is `dbutils`? | A utility library for file operations, secrets, widgets, and notebook control. |
| 6 | What is a widget? | An input control that makes a notebook parameterized. |
| 7 | What is Delta Lake? | A storage layer adding ACID transactions and time travel to data lakes. |

## **6. My Notes Index**

| Topic | File |
| --- | --- |
| Unity Catalog basics | `Readme.md` (Part 1) |
| Unity Catalog governance and sharing | `Unity_Catalog_Governance_and_Sharing.md` (Part 2) |
| BI tools integration | `BI_Tools_Integration_with_Databricks.md` (Part 3) |