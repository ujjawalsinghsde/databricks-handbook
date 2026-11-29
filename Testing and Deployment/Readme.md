# **Testing and Deployment in Databricks (Git, CI/CD, Asset Bundles)**

## **1. The Big Picture**
A professional Databricks project follows the same flow as any software project:

```
Code in Git  →  Pull Request  →  Automated Tests  →  Deploy to Dev  →  Deploy to Staging  →  Deploy to Prod
```

**Interview answer:**

"We keep all code in Git, run automated tests on every pull request, and deploy using Databricks Asset Bundles through a CI/CD pipeline like GitHub Actions. The pipeline authenticates with a service principal, so no deployment depends on a person's account."

## **2. Testing Strategy**

| Type            | What it tests                                  | Tool                                   |
| --------------- | ---------------------------------------------- | -------------------------------------- |
| Unit test       | One function or transformation                 | `pytest`, local Spark or Databricks Connect |
| Integration test | Several steps or tables working together      | Job run on a dev workspace             |
| End-to-end test | Full pipeline from source to final table       | Job run on staging                     |
| Data quality    | Values and schema meet expectations            | Pipeline expectations, assertions      |

### **Rule 1: Keep logic in functions, not in notebook cells**
Notebook logic is hard to test. Put transformations in plain Python files and keep the notebook thin.

```python
# src/transforms.py
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def clean_customers(df: DataFrame) -> DataFrame:
    return (df.dropDuplicates(["customer_id"])
              .withColumn("email", F.lower(F.trim("email"))))
```

```python
# tests/test_transforms.py
from src.transforms import clean_customers

def test_clean_customers(spark):
    df = spark.createDataFrame(
        [(1, " A@X.com "), (1, " A@X.com ")], ["customer_id", "email"])
    result = clean_customers(df).collect()
    assert len(result) == 1
    assert result[0]["email"] == "a@x.com"
```

### **Rule 2: Keep tests outside the deployed notebooks**
Put tests in a separate `tests/` folder so they run in CI and are not deployed to production.

### **Where can unit tests run?**

| Option               | Good for                                              |
| -------------------- | ----------------------------------------------------- |
| Local Spark session  | Fast tests in CI, no Databricks needed                |
| Databricks Connect   | Running tests locally against real Databricks compute |

### **Data quality checks**
Use **pipeline expectations** (Delta Live Tables / Lakeflow Declarative Pipelines) to enforce rules during processing:

```sql
CREATE OR REFRESH STREAMING TABLE customers_clean (
  CONSTRAINT valid_email EXPECT (email IS NOT NULL) ON VIOLATION DROP ROW
)
AS SELECT * FROM STREAM(customers_raw);
```

| Expectation action          | Behavior                                    |
| --------------------------- | ------------------------------------------- |
| `EXPECT` (no action)        | Keep the row, record the violation metric   |
| `ON VIOLATION DROP ROW`     | Drop the bad row                            |
| `ON VIOLATION FAIL UPDATE`  | Stop the pipeline run                       |

### **Testing notebooks with `dbutils.notebook.run`**
Useful for simple integration checks, but not a replacement for proper unit tests.

```python
result = dbutils.notebook.run("./transform", 600, {"env": "test"})
assert result == "success"
```

## **3. Git Integration (Git Folders)**
Databricks **Git folders** (formerly Repos) connect the workspace to GitHub, GitLab, Bitbucket, or Azure DevOps.

| Task                  | Where it is done                                |
| --------------------- | ----------------------------------------------- |
| Edit and commit code  | Git folder in the workspace, or local IDE       |
| Review code           | Pull request in the Git provider                |
| Run tests             | CI pipeline                                     |
| Deploy to environments | CI/CD pipeline (not manual pulls)              |

### **Recommended branching**

| Branch      | Purpose                                        |
| ----------- | ---------------------------------------------- |
| `feature/*` | Individual developer work                      |
| `main`      | Reviewed code, source for deployment           |

A simple model is **feature branches into `main`**, with environments handled by **deployment targets** (dev, staging, prod), not by separate long-lived branches for each environment.

**Production rule:** Production workspaces should not be edited by hand. Code reaches production only through the pipeline.

## **4. Databricks Asset Bundles (DABs)**
Asset Bundles are the recommended way to deploy on Databricks. A bundle describes your **jobs, pipelines, and notebooks as code** in a `databricks.yml` file, so deployments are repeatable and the same project can deploy to different environments.

### **Why bundles?**

| Problem with manual or script-based deployment      | How bundles solve it                              |
| --------------------------------------------------- | ------------------------------------------------- |
| `jobs create` run twice makes duplicate jobs        | `bundle deploy` updates the existing job          |
| Different settings per environment                  | **Targets** (dev, staging, prod) override settings |
| Resources defined in many scripts                   | One YAML file defines everything                  |
| Hard to validate before deploying                   | `bundle validate`                                 |

### **Example `databricks.yml`**

```yaml
bundle:
  name: etl_project

resources:
  jobs:
    etl_job:
      name: etl-job-${bundle.target}
      tasks:
        - task_key: transform
          notebook_task:
            notebook_path: ./notebooks/transform.py
          job_cluster_key: main_cluster
      job_clusters:
        - job_cluster_key: main_cluster
          new_cluster:
            spark_version: 15.4.x-scala2.12   # use a current LTS
            node_type_id: i3.xlarge
            num_workers: 2

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://dbc-dev-xxxx.cloud.databricks.com

  prod:
    mode: production
    workspace:
      host: https://dbc-prod-xxxx.cloud.databricks.com
    run_as:
      service_principal_name: "<service-principal-application-id>"
```

### **Main bundle commands**

```bash
databricks bundle validate -t dev     # check configuration
databricks bundle deploy   -t dev     # deploy to dev
databricks bundle run etl_job -t dev  # run the job
databricks bundle deploy   -t prod    # deploy to prod
```

**Interview answer:**

"Asset Bundles let us define jobs and pipelines in YAML and deploy them to dev, staging and prod using targets. Deployments are idempotent, so running them again updates resources instead of creating duplicates."

## **5. CI/CD Pipeline with GitHub Actions**

```yaml
name: ci-cd

on:
  pull_request:
  push:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - run: pip install -r requirements.txt
      - run: pytest tests/

  deploy:
    needs: test
    if: github.ref == 'refs/heads/main'
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle deploy -t prod
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_CLIENT_ID: ${{ secrets.DATABRICKS_CLIENT_ID }}
          DATABRICKS_CLIENT_SECRET: ${{ secrets.DATABRICKS_CLIENT_SECRET }}
```

| Stage          | When it runs            | What it does                                |
| -------------- | ----------------------- | ------------------------------------------- |
| Test           | Every pull request and push | Runs `pytest` unit tests                |
| Deploy         | Only after merge to `main` | Deploys the bundle to production         |

### **Authentication in CI/CD**
- Use a **service principal with OAuth M2M** (client ID and secret), not a personal access token tied to a person.
- Store these values in **GitHub secrets**, never in the repository.

## **6. Suggested Project Structure**

```
my_project/
├── databricks.yml          # bundle definition (jobs, targets)
├── src/
│   └── transforms.py       # reusable logic
├── notebooks/
│   └── transform.py        # thin notebook calling src code
├── tests/
│   └── test_transforms.py  # unit tests
├── requirements.txt
├── .github/workflows/
│   └── ci-cd.yml
└── README.md
```

## **7. Corrections from the Original Notes**

| Common practice in older notes                         | Current recommendation                                          |
| ------------------------------------------------------ | --------------------------------------------------------------- |
| `pip install databricks-cli` (legacy CLI)              | Use the new standalone **Databricks CLI**                        |
| `databricks workspace import_dir` and `jobs create`    | Use **Asset Bundles** (`bundle deploy`)                          |
| Deploy production by importing into a `/Repos/...` path | Deploy bundles to the workspace; do not hand-edit prod         |
| Personal access token in CI/CD                         | Service principal with OAuth M2M                                |
| One long-lived branch per environment                  | Feature branches into `main`, environments as bundle targets    |
| `EXPECT email IS NOT NULL ON VIOLATION DROP ROW`       | Use `CONSTRAINT name EXPECT (condition) ON VIOLATION ...`       |
| Old runtime such as 13.3 in examples                   | Use a current LTS runtime                                       |

## **8. Best Practices**
- Keep business logic in tested Python modules, notebooks stay thin.
- Run tests automatically on every pull request.
- Use **branch protection** and required reviews on `main`.
- Never deploy to production by hand.
- Deploy with a **service principal**, store credentials in CI secrets.
- Keep environment differences in bundle **targets**, not in code.

## **9. Quick Interview Revision**

| # | Interview Question                              | One-Line Answer                                                                                     |
| - | ----------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| 1 | How do you test Databricks code?                | Put logic in Python modules, unit test with `pytest`, and run integration tests as jobs.            |
| 2 | Why keep logic out of notebook cells?           | Functions in modules are easy to import and unit test; notebook cells are not.                      |
| 3 | What are Git folders?                           | Workspace folders (formerly Repos) connected to a Git provider.                                     |
| 4 | What are Databricks Asset Bundles?              | YAML-based definitions of jobs and pipelines that deploy repeatably to multiple environments.       |
| 5 | What are bundle targets?                        | Named environments (dev, staging, prod) with their own settings.                                    |
| 6 | Why are bundles better than `jobs create` scripts? | Deployment is idempotent and validated, with no duplicate jobs.                                  |
| 7 | How should CI/CD authenticate?                  | With a service principal using OAuth M2M, stored in CI secrets.                                     |
| 8 | When does production deployment run?            | Only after tests pass and code is merged to `main`.                                                 |
| 9 | What are pipeline expectations?                 | Data quality rules that keep, drop, or fail on bad records.                                         |
| 10 | Which databricks commands do you use for bundles? | `bundle validate`, `bundle deploy`, and `bundle run`.                                             |