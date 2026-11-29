# **Unity Catalog in Databricks**

## **1. What is Unity Catalog?**
**Unity Catalog is a centralized governance and security layer in Databricks that manages data access, permissions, and metadata across different workspaces.**

In simple words:

Imagine your company has multiple teams working on different projects. They all use Databricks and access different tables.

Unity Catalog helps you:

- Manage who can access which tables.
- Control read and write permissions.
- Organize tables, schemas, and catalogs.
- Track data lineage (where data comes from and where it goes).
- Manage access to files, volumes, and other data assets.

**Interview answer:**

"Unity Catalog is a centralized governance solution in Databricks. It helps us manage data access, permissions, metadata, and data lineage across multiple workspaces. Instead of managing permissions separately for each workspace, we can manage them centrally."

## **2. Unity Catalog Architecture**
This is one of the most important interview questions.

Unity Catalog follows a three-level namespace structure:

**Catalog**

Top-level container

**Schema (Database)**

Groups related tables and views

**Tables / Views / Volumes**

Actual data objects

Catalog → Schema → Table

For example:

```
production_catalog.sales.orders
```

Here:

- `production_catalog` → Catalog
- `sales` → Schema
- `orders` → Table

Think of it like this:

| Unity Catalog | Real-world example      |
| ------------- | ----------------------- |
| Catalog       | Office building         |
| Schema        | Department              |
| Table         | Files inside department |

## **3. Main Components of Unity Catalog**

| Component           | Purpose                                                   |
| ------------------- | --------------------------------------------------------- |
| Metastore           | Central container that manages metadata and governance    |
| Catalog             | Organizes schemas                                         |
| Schema              | Organizes tables and views                                |
| Tables              | Stores structured data                                    |
| Views               | Stores SQL query definitions                              |
| Volumes             | Manages files such as CSV, JSON, and PDFs                 |
| External Locations  | Provides governed access to cloud storage                 |
| Storage Credentials | Stores authentication references for cloud storage access |

## **4. What is a Metastore?**
A metastore is the top-level container for Unity Catalog governance.

It manages:

- Metadata of catalogs, schemas, and tables.
- Permissions and access control.
- Data lineage.
- Relationships between data objects.

**Interview answer:**

"Metastore is the top-level governance container in Unity Catalog. It maintains metadata and permissions for data assets and allows multiple Databricks workspaces to share centralized governance."

## **5. Managed vs External Tables in Unity Catalog**
This is a very important question, especially if you have worked on migrating external tables to managed Iceberg tables.

| Managed Table                                        | External Table                                                |
| ---------------------------------------------------- | ------------------------------------------------------------- |
| Databricks manages the table's storage lifecycle.    | User manages the underlying storage location.                 |
| Databricks decides the storage location.             | User specifies the storage location.                          |
| Dropping the table also deletes its underlying data. | Dropping the table removes metadata, not the underlying data. |
| Easier lifecycle management.                         | More control over storage.                                    |

Example:

**Managed table:**

```
CREATE TABLE prod_catalog.sales.orders (
    order_id INT,
    amount DOUBLE
);
```

**External table:**

```
CREATE TABLE prod_catalog.sales.orders_external (
    order_id INT,
    amount DOUBLE
)
LOCATION 's3://my-bucket/orders/';
```

**Interview answer:**

"In a managed table, Databricks manages both the table metadata and the underlying data lifecycle. In an external table, Databricks manages the metadata, but the user controls the underlying storage location and data lifecycle."

## **6. What are Grants and Permissions?**
Unity Catalog provides fine-grained access control.

For example, suppose:

- Data engineering team needs read and write access.
- Data analyst team needs only read access.
- Other users should not access the data.

We can manage this using SQL GRANT statements.

```
GRANT SELECT
ON TABLE prod_catalog.sales.orders
TO `analyst_group`;
```

Give write permission:

```
GRANT MODIFY
ON TABLE prod_catalog.sales.orders
TO `data_engineering_group`;
```

Check permissions:

```
SHOW GRANTS ON TABLE prod_catalog.sales.orders;
```

## **7. What is Data Lineage?**
Data lineage tracks how data moves from source to destination.

For example:

**Source**

AWS S3 / Redshift

**Bronze Table**

Raw data

**Silver Table**

Cleaned and transformed data

**Gold Table**

Business-ready data

If someone asks where a particular Gold table gets its data from, lineage helps us trace it back to the source.

**Interview answer:**

"Data lineage helps us track the flow of data from source to destination. In Unity Catalog, we can understand which tables are used to create other tables and identify upstream and downstream dependencies."

## **8. Unity Catalog vs Hive Metastore**

| Hive Metastore                  | Unity Catalog                             |
| ------------------------------- | ----------------------------------------- |
| Older governance solution.      | Modern centralized governance solution.   |
| Generally workspace-specific.   | Can be shared across multiple workspaces. |
| Limited centralized governance. | Centralized access control.               |
| Limited lineage capabilities.   | Built-in data lineage.                    |
| Less granular governance.       | Fine-grained permissions.                 |

## **9. Most Important Interview Questions**
Practice these questions:

**Quick interview revision**

| # | Interview Question                                            | One-Line Answer                                                                                                                                |
| - | ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| 1 | What is Unity Catalog?                                        | Unity Catalog is a centralized governance solution in Databricks used to manage data access, permissions, metadata, and lineage.               |
| 2 | What is the three-level namespace?                            | It is a structure of **Catalog → Schema → Table**, used to organize data objects.                                                              |
| 3 | What is a Metastore?                                          | A Metastore is the top-level container that manages metadata, permissions, and governance for Unity Catalog.                                   |
| 4 | Can multiple workspaces use the same Unity Catalog Metastore? | Yes, multiple Databricks workspaces can share the same Metastore for centralized governance.                                                   |
| 5 | Difference between Managed and External Tables?               | In Managed Tables, Databricks manages the data lifecycle; in External Tables, users manage the underlying storage location and data lifecycle. |
| 6 | What is Data Lineage?                                         | Data Lineage tracks the flow of data from source to destination and shows upstream and downstream dependencies.                                |
| 7 | What are External Locations?                                  | External Locations connect cloud storage paths (S3, ADLS, GCS) with storage credentials to provide governed access.                            |
| 8 | How do you provide table access?                              | We use SQL `GRANT` statements to provide permissions such as `SELECT` and `MODIFY` to users or groups.                                         |
