# **Unity Catalog Governance: Identities, Privileges, Data Security and Delta Sharing**

## **1. Identities in Databricks**
Unity Catalog does **not create or store users itself**. It uses identities that live at the **Databricks account level**.

There are three types of identities:

| Identity          | What it is                                   | Typical use                                   |
| ----------------- | -------------------------------------------- | --------------------------------------------- |
| User              | A human identity (email-based)               | Engineers, analysts                           |
| Group             | A collection of users, groups, and SPs       | `data_engineering_group`, `analyst_group`     |
| Service Principal | A non-human identity                         | Jobs, CI/CD pipelines, external tools         |

**Interview answer:**

"Unity Catalog uses account-level identities: users, groups and service principals. We assign permissions to groups rather than individuals, and use service principals to run production jobs so they don't depend on any person's account."

### **How identities get into Databricks**

| Method                  | Description                                                    |
| ----------------------- | -------------------------------------------------------------- |
| SCIM provisioning       | Automatically syncs users and groups from Okta, Azure AD, etc. |
| Account console         | Manual creation of users, groups, service principals           |
| Identity federation     | Account-level identities are assigned to workspaces            |
| Terraform / REST API    | Automated, repeatable setup for large organizations            |

**Key point:** Groups should be managed in the identity provider (IdP) and synced via SCIM. Avoid managing group membership manually in Databricks.

### **Admin roles (commonly asked)**

| Role            | Scope                                                          |
| --------------- | -------------------------------------------------------------- |
| Account admin   | Manages the account, workspaces, users, and metastores         |
| Metastore admin | Manages the metastore and can grant privileges on its objects  |
| Workspace admin | Manages workspace settings, clusters, and workspace users      |

## **2. Privilege Model: How Permissions Really Work**

### **Securable objects**
A securable object is anything you can grant access on: metastore, catalog, schema, table, view, volume, function, model, external location, storage credential, share, and recipient.

### **Privilege inheritance**
Privileges granted on a parent object are **inherited by all child objects**.

```
GRANT SELECT ON CATALOG prod_catalog TO `analyst_group`;
```

This gives `SELECT` on **all current and future** schemas and tables in that catalog.

**Interview answer:**

"Unity Catalog privileges are inherited downwards. If I grant SELECT on a schema, the user can read all tables in that schema, including new ones created later."

### **The USE rule (very common mistake)**
To read a table, a user needs **all** of these:

| Level   | Privilege needed |
| ------- | ---------------- |
| Catalog | `USE CATALOG`    |
| Schema  | `USE SCHEMA`     |
| Table   | `SELECT`         |

Having `SELECT` on a table alone is **not enough**. Without `USE CATALOG` and `USE SCHEMA`, the user cannot reach the table.

```sql
GRANT USE CATALOG ON CATALOG prod_catalog TO `analyst_group`;
GRANT USE SCHEMA  ON SCHEMA  prod_catalog.sales TO `analyst_group`;
GRANT SELECT      ON TABLE   prod_catalog.sales.orders TO `analyst_group`;
```

### **Common privileges**

| Object   | Privileges                                                     |
| -------- | -------------------------------------------------------------- |
| Catalog  | `USE CATALOG`, `CREATE SCHEMA`, `ALL PRIVILEGES`               |
| Schema   | `USE SCHEMA`, `CREATE TABLE`, `CREATE VOLUME`, `CREATE FUNCTION` |
| Table    | `SELECT`, `MODIFY`                                             |
| Volume   | `READ VOLUME`, `WRITE VOLUME`                                  |
| Function | `EXECUTE`                                                      |
| Any      | `BROWSE` (see metadata only, not the data)                     |

### **Ownership**
- Every object has **one owner** (a user, group, or service principal).
- The owner has full control and can grant privileges on that object.
- Best practice: make a **group or service principal** the owner, not an individual.

```sql
ALTER TABLE prod_catalog.sales.orders OWNER TO `data_engineering_group`;
```

### **REVOKE**
```sql
REVOKE SELECT ON TABLE prod_catalog.sales.orders FROM `analyst_group`;
```

Unity Catalog follows an **allow-only** model. There is no `DENY`. If no privilege is granted, access is blocked.

## **3. Row-Level and Column-Level Security**
Table-level grants are not always enough. Sometimes users can read a table but should not see every row or every column value.

### **Row filters**
Show only the rows a user is allowed to see.

```sql
CREATE FUNCTION prod_catalog.security.region_filter(region STRING)
RETURN IS_ACCOUNT_GROUP_MEMBER('admin_group') OR region = 'INDIA';

ALTER TABLE prod_catalog.sales.orders
SET ROW FILTER prod_catalog.security.region_filter ON (region);
```

### **Column masks**
Hide or mask sensitive column values.

```sql
CREATE FUNCTION prod_catalog.security.mask_email(email STRING)
RETURN CASE
  WHEN IS_ACCOUNT_GROUP_MEMBER('pii_group') THEN email
  ELSE '*****@*****.com'
END;

ALTER TABLE prod_catalog.sales.customers
ALTER COLUMN email SET MASK prod_catalog.security.mask_email;
```

### **Dynamic views (older approach)**
A view that uses functions such as `IS_ACCOUNT_GROUP_MEMBER()` to change results by user. Row filters and column masks are the newer, cleaner approach, since they are applied directly on the table.

| Approach        | Applied on | Use case                   |
| --------------- | ---------- | -------------------------- |
| Row filter      | Table      | Restrict visible rows      |
| Column mask     | Column     | Hide sensitive values      |
| Dynamic view    | View       | Older workaround           |

**Interview answer:**

"For fine-grained security I use row filters to control which rows a user sees and column masks to hide sensitive columns like email or SSN, based on group membership."

## **4. External Locations and Storage Credentials (Deep Dive)**
These are how Unity Catalog governs access to cloud storage like S3, ADLS, or GCS.

```
Storage Credential  →  External Location  →  External Table / Volume
(how to authenticate)  (which path)           (data object)
```

| Object              | Purpose                                                        |
| ------------------- | -------------------------------------------------------------- |
| Storage Credential  | Holds the cloud identity (e.g., an AWS IAM role) used to access storage |
| External Location   | Links a storage path (e.g., `s3://bucket/path`) with a storage credential |

```sql
CREATE EXTERNAL LOCATION sales_landing
URL 's3://my-bucket/sales/'
WITH (STORAGE CREDENTIAL my_iam_role_cred);
```

### **Privileges on external locations**

| Privilege                | Meaning                                         |
| ------------------------ | ----------------------------------------------- |
| `CREATE EXTERNAL TABLE`  | Create external tables on this path             |
| `CREATE EXTERNAL VOLUME` | Create external volumes on this path            |
| `READ FILES`             | Read files directly from the path               |
| `WRITE FILES`            | Write files directly to the path                |

**Key point:** Users never need direct IAM access to the bucket. Databricks uses the storage credential on their behalf, so access is governed centrally.

## **5. Delta Sharing**
Delta Sharing is an **open protocol** for securely sharing **live data** without copying it.

### **Two sharing modes (important)**

| Mode                       | Recipient                                | How access works                       |
| -------------------------- | ---------------------------------------- | -------------------------------------- |
| Databricks-to-Databricks   | Another Databricks workspace with Unity Catalog | Uses a **sharing identifier**, no token needed |
| Open sharing               | Any platform (Pandas, Power BI, Spark, etc.)    | Uses a **bearer token / credential file** |

### **Key objects**

| Object    | Description                                        |
| --------- | -------------------------------------------------- |
| Share     | Read-only collection of tables, views, volumes     |
| Recipient | The external party that receives the share         |
| Provider  | The organization that shares the data              |

### **Setup example**

```sql
-- 1. Create a share
CREATE SHARE monthly_sales;

-- 2. Add a table to the share
ALTER SHARE monthly_sales ADD TABLE prod_catalog.sales.orders;

-- 3a. Recipient on Databricks (D2D) using their sharing identifier
CREATE RECIPIENT partner_databricks
USING ID 'aws:us-west-2:<metastore-uuid>';

-- 3b. Recipient outside Databricks (open sharing, token-based)
CREATE RECIPIENT partner_external;

-- 4. Give the recipient access to the share
GRANT SELECT ON SHARE monthly_sales TO RECIPIENT partner_databricks;
```

### **Key points**
- Recipients get **read-only** access.
- No data copy: the recipient reads from the provider's storage.
- Access can be revoked anytime with `REVOKE`.
- Open-sharing tokens can be rotated or have an expiry set.

**Interview answer:**

"Delta Sharing lets us share live Delta tables securely without copying data. For Databricks recipients we use a sharing identifier, and for non-Databricks consumers like Power BI or Pandas we use token-based open sharing. Recipients always get read-only access."

## **6. Auditing Access (Bonus)**
Unity Catalog records who accessed what through **system tables** such as `system.access.audit` and `system.access.table_lineage`. These help answer questions like "who read this sensitive table last week?"

## **7. Best Practices**
- Grant privileges to **groups**, never to individual users.
- Manage groups in the IdP and sync with SCIM.
- Use **service principals** for production jobs and CI/CD.
- Grant at the **catalog or schema level** to reduce the number of grants.
- Make groups or service principals the **owners** of objects.
- Use **row filters and column masks** for PII.
- Manage permissions with **Terraform** for repeatability.

## **8. Quick Interview Revision**

| # | Interview Question                                      | One-Line Answer                                                                                          |
| - | ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| 1 | Where does Unity Catalog get users and groups?          | From account-level identities, usually synced from an IdP using SCIM.                                    |
| 2 | What is a service principal?                            | A non-human identity used for jobs, automation, and CI/CD.                                               |
| 3 | What are the three identity types?                      | Users, groups, and service principals.                                                                   |
| 4 | Are privileges inherited?                               | Yes, privileges on a parent (catalog/schema) are inherited by child objects.                             |
| 5 | What do you need to read a table?                       | `USE CATALOG`, `USE SCHEMA`, and `SELECT`.                                                               |
| 6 | Does Unity Catalog support DENY?                        | No, it is allow-only; no grant means no access.                                                          |
| 7 | How do you hide rows or sensitive columns?              | Use row filters and column masks.                                                                        |
| 8 | How do Storage Credential and External Location differ? | The credential is the authentication identity; the location is the storage path linked to that credential. |
| 9 | What are the two Delta Sharing modes?                   | Databricks-to-Databricks (sharing identifier) and open sharing (token).                                  |
| 10 | Can a Delta Sharing recipient write data?              | No, recipients get read-only access.                                                                     |