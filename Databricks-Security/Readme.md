# **Databricks Security: Layers, Secrets, and Data-Level Protection**

## **1. Security Layers in Databricks**
Databricks security is built in layers. A good way to remember it is: **Who are you? → What can you do? → Is the data protected? → Can you reach the network? → Is it logged?**

| Layer              | Question it answers           | Main features                                                              |
| ------------------ | ----------------------------- | -------------------------------------------------------------------------- |
| Authentication     | Who are you?                  | SSO, SCIM, OAuth, personal access tokens                                   |
| Authorization      | What are you allowed to do?   | Unity Catalog privileges, workspace ACLs, secret ACLs                      |
| Data protection    | Is data safe at rest and in transit? | TLS in transit, cloud encryption at rest, customer-managed keys     |
| Network security   | Can you reach the platform?   | IP access lists, PrivateLink, secure cluster connectivity, customer-managed VPC |
| Auditing           | What happened and who did it? | Audit logs, system tables                                                  |

**Interview answer:**

"Databricks provides layered security: SSO and OAuth for authentication, Unity Catalog for authorization, encryption in transit and at rest, network controls like IP access lists and PrivateLink, and audit logs for monitoring."

### **Network security terms (commonly asked)**

| Term                              | Meaning                                                                 |
| --------------------------------- | ----------------------------------------------------------------------- |
| IP access lists                   | Allow workspace access only from approved IP ranges                     |
| Secure cluster connectivity       | Cluster nodes have **no public IPs**; they connect out to the control plane |
| PrivateLink                       | Private connectivity so traffic does not travel over the public internet |
| Customer-managed VPC              | You control the network where the data plane runs                       |
| Customer-managed keys (CMK)       | You control the encryption keys for data and workspace storage          |

## **2. Secret Management**
Secrets let you use passwords, API keys and tokens in code **without writing them in notebooks or repos**.

### **Core concepts**

| Concept      | Meaning                                                              |
| ------------ | -------------------------------------------------------------------- |
| Secret       | A key-value pair holding a sensitive value                           |
| Secret scope | A named, access-controlled container that holds secrets              |
| Secret ACL   | Permission on a scope for a user or group                            |

### **Secret scope types**

| Type                       | Where secrets are stored                                  |
| -------------------------- | --------------------------------------------------------- |
| Databricks-backed scope    | Encrypted store managed by Databricks (works on all clouds) |
| Key Vault-backed scope     | Azure Key Vault (Azure Databricks only)                   |

On AWS, the common choice is a **Databricks-backed scope**. If your organization uses AWS Secrets Manager, you usually fetch from it directly using an IAM role instead.

### **Secret ACL permissions**

| Permission | What it allows                                |
| ---------- | --------------------------------------------- |
| `READ`     | Read secret values and list secrets           |
| `WRITE`    | Read, write and delete secrets                |
| `MANAGE`   | Everything above plus managing scope ACLs     |

### **Commands (new Databricks CLI)**

```bash
databricks secrets create-scope my-scope
databricks secrets put-secret my-scope db-password
databricks secrets list-secrets my-scope
databricks secrets put-acl my-scope analyst_group READ
```

### **Using secrets in a notebook**

```python
password = dbutils.secrets.get(scope="my-scope", key="db-password")

df = (spark.read.format("jdbc")
      .option("url", "jdbc:postgresql://host:5432/db")
      .option("user", "etl_user")
      .option("password", password)
      .load())
```

### **Using secrets in cluster Spark config**

```
spark.hadoop.fs.s3a.secret.key {{secrets/my-scope/aws-secret-key}}
```

### **Important points**
- Secret values print as `[REDACTED]` in notebook output.
- Redaction is **not a perfect protection**: a user with `READ` access can still get the value by transforming it (for example, printing it character by character). Control access with ACLs, do not rely on redaction.
- Give jobs and pipelines access through a **service principal**, and give the scope `READ` only to the groups that need it.
- For AWS credentials, prefer **IAM roles or Unity Catalog storage credentials** over storing keys in secrets.

**Interview answer:**

"I store credentials in a secret scope and read them with `dbutils.secrets.get`, so nothing sensitive is in the notebook or Git. I restrict who can read the scope using secret ACLs and, where possible, use IAM roles or storage credentials so no long-lived keys are needed."

## **3. Data-Level Security: Which Approach to Use?**
The detailed syntax for row filters and column masks is in Part 2. This section helps you **choose** the right approach.

| Approach                  | How it works                                           | When to use                                                  |
| ------------------------- | ------------------------------------------------------ | ------------------------------------------------------------ |
| Table privileges          | Grant or revoke access to the whole table              | Simple, all-or-nothing access                                |
| Row filter                | Rule on the table that hides rows                      | Different users should see different rows                    |
| Column mask               | Rule on a column that hides or masks values            | Sensitive columns such as PII or salary                      |
| Dynamic view              | View that changes results by user or group             | Older workloads, or when a view is already the access layer  |
| Separate view per group   | A different view for each audience                     | Very few groups, simple needs (does not scale)               |

### **Scalable pattern for Row-Level Security: the mapping table**
Instead of hardcoding users in the logic, keep access rules in a table.

```sql
-- Access mapping table
CREATE TABLE prod_catalog.security.user_region_map (
  group_name STRING,
  region     STRING
);

-- Row filter function using the mapping
CREATE FUNCTION prod_catalog.security.region_filter(region STRING)
RETURN EXISTS (
  SELECT 1
  FROM prod_catalog.security.user_region_map m
  WHERE m.region = region
    AND is_account_group_member(m.group_name)
);
```

Now access changes by updating one small table, not by editing every view or function.

### **Dynamic view example (group-based masking)**

```sql
CREATE OR REPLACE VIEW prod_catalog.sales.secure_sales AS
SELECT
  order_id,
  region,
  CASE WHEN is_account_group_member('managers') THEN revenue ELSE NULL END AS revenue
FROM prod_catalog.sales.sales;
```

### **Group functions: which one to use?**

| Function                     | Checks                                  | Recommendation                       |
| ---------------------------- | --------------------------------------- | ------------------------------------ |
| `is_account_group_member()`  | Account-level groups                    | **Recommended with Unity Catalog**   |
| `is_member()`                | Workspace-level groups                  | Legacy; avoid in Unity Catalog       |
| `current_user()`             | Username of the person running the query | Avoid hardcoding user emails        |

### **Best practices**
- Check **groups**, not individual emails, inside security logic.
- Mask sensitive data instead of blocking the whole table when analysts still need the other columns.
- Apply rules at the **table level** (row filters and masks) so they work no matter how users access the data. A view can be bypassed if users also have direct access to the base table.
- Test by running queries as users from different groups.

## **4. Tag-Based Governance (ABAC)**
Instead of applying rules table by table, you **tag** objects (for example, a column tagged `pii=true`) and apply a policy to the tag. Access policies then follow the tag automatically.

**Interview answer:**

"Attribute-based access control lets us govern by tags such as `pii` instead of setting rules on each table, which scales better for large catalogs. This is a newer capability, so I confirm availability in our workspace."

## **5. Corrections from the Original Notes**
Some examples in common online notes are not correct for Unity Catalog:

| Common claim                                      | Correct information                                                                 |
| ------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `GRANT SELECT(col1, col2) ON TABLE ...`           | Unity Catalog has **no column-level GRANT**. Use column masks or views instead.     |
| `GRANT USAGE ON CATALOG`                          | Use `USE CATALOG` and `USE SCHEMA`.                                                 |
| `current_user_region()` function                  | Not a built-in function; use a mapping table as shown above.                        |
| `databricks secrets put --scope --key` (old CLI)  | New CLI uses `put-secret <scope> <key>`.                                            |
| Secrets are safe because they are redacted        | Redaction can be bypassed; use ACLs.                                                |

## **6. Quick Interview Revision**

| # | Interview Question                                  | One-Line Answer                                                                                         |
| - | --------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| 1 | What are the security layers in Databricks?         | Authentication, authorization, data protection, network security, and auditing.                         |
| 2 | What is secure cluster connectivity?                | Cluster nodes have no public IPs and connect outbound to the control plane.                             |
| 3 | What is a secret scope?                             | A named, access-controlled container for secrets.                                                       |
| 4 | How do you read a secret?                           | `dbutils.secrets.get(scope, key)`.                                                                      |
| 5 | Are redacted secrets fully safe?                    | No, a user with READ access can still extract the value, so control access with ACLs.                   |
| 6 | Secret ACL permission levels?                       | READ, WRITE, and MANAGE.                                                                                |
| 7 | Does Unity Catalog support column-level GRANT?      | No; use column masks or views for column protection.                                                    |
| 8 | Which group function for Unity Catalog?             | `is_account_group_member()` rather than `is_member()`.                                                  |
| 9 | Why is a mapping table good for row-level security? | Access rules are stored in one table, so changes do not require editing every view or function.         |
| 10 | Row filter vs dynamic view?                        | A row filter is attached to the table and cannot be bypassed; a view can be bypassed with direct table access. |