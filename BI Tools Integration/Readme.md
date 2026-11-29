# **BI Tools Integration with Databricks (Power BI and Tableau)**

## **1. What is BI Integration in Databricks?**
BI integration lets business users connect tools like **Power BI** and **Tableau** directly to data in the Lakehouse, without copying data into another system.

In simple words:

The data engineering team builds Gold tables in Databricks. Analysts open Power BI or Tableau, connect to Databricks, and build dashboards on those tables.

**Interview answer:**

"BI tools connect to Databricks through a SQL Warehouse using the Databricks ODBC or JDBC driver, or a native connector. We use Gold-layer tables as the reporting layer, and Unity Catalog controls what each user can see."

## **2. How the Connection Works**

```
Power BI / Tableau  →  Driver / Connector  →  SQL Warehouse  →  Unity Catalog Tables
```

Every BI connection needs the same three details:

| Detail          | Example                                      | Where to find it                          |
| --------------- | -------------------------------------------- | ----------------------------------------- |
| Server Hostname | `dbc-xxxxxxxx-xxxx.cloud.databricks.com`     | SQL Warehouse → Connection details tab    |
| HTTP Path       | `/sql/1.0/warehouses/abc123def456`           | SQL Warehouse → Connection details tab    |
| Port            | `443`                                        | Fixed (HTTPS)                             |

Plus an **authentication method** (see section 5).

**Why SQL Warehouse and not a cluster?**
Databricks recommends SQL Warehouses for BI because they are optimized for SQL, scale for many concurrent users, and have better cost control through auto-stop. Connecting to an all-purpose cluster technically works, but it is not recommended for dashboards.

## **3. SQL Warehouse Types**
This is a common interview topic for BI workloads.

| Type        | Key point                                                                 |
| ----------- | ------------------------------------------------------------------------- |
| Serverless  | Starts in seconds, managed by Databricks, best for BI and bursty workloads |
| Pro         | More features than Classic, but compute runs in your cloud account, slower startup |
| Classic     | Basic SQL support, compute in your cloud account, slowest startup          |

**Interview answer:**

"For BI dashboards I prefer a Serverless SQL Warehouse because it starts quickly and scales with concurrent users, which gives analysts a much better experience."

### **Important warehouse settings**

| Setting              | Why it matters                                                       |
| -------------------- | -------------------------------------------------------------------- |
| Auto-stop            | Stops idle warehouse to save cost                                    |
| Cluster size         | Bigger size makes each individual query faster                       |
| Min / max clusters   | Scaling out handles more concurrent users (not faster single queries) |
| Permission `CAN USE` | User needs this on the warehouse to run queries on it                |

**Key point:** Bigger warehouse size = faster individual queries. More clusters = more concurrent users. They solve different problems.

## **4. Connecting Power BI**

### **Option A: Partner Connect (quick setup)**
1. In the Databricks workspace, open **Partner Connect**.
2. Select **Power BI** and choose a SQL Warehouse.
3. Download the generated connection file and open it in Power BI Desktop.
4. Sign in and select your tables.

### **Option B: Manual connection (more control)**
1. In Power BI Desktop, go to **Get Data → Databricks**.
2. Enter **Server Hostname** and **HTTP Path**.
3. Choose the connection mode (Import or DirectQuery).
4. Sign in with OAuth or a personal access token.
5. Select catalog, schema and tables.

### **Import vs DirectQuery (very important)**

| Feature             | Import Mode                          | DirectQuery Mode                          |
| ------------------- | ------------------------------------ | ----------------------------------------- |
| Where data lives    | Copied into Power BI                 | Stays in Databricks                       |
| Speed               | Very fast (in-memory)                | Depends on warehouse performance          |
| Data freshness      | As fresh as the last refresh         | Near real-time                            |
| Dataset size        | Limited by Power BI capacity         | Handles very large data                   |
| Databricks cost     | Only during refresh                  | Every dashboard interaction runs queries  |
| Best for            | Small/medium data, speed             | Large data, fresh data                    |

**Interview answer:**

"I use Import mode when data is small and speed matters, and DirectQuery when the data is very large or needs to be near real-time. With DirectQuery, every click can trigger a query, so warehouse sizing and caching become important."

## **5. Connecting Tableau**

### **Option A: Partner Connect**
1. Open **Partner Connect** and select **Tableau**.
2. Choose a SQL Warehouse.
3. Open the downloaded connection file in Tableau Desktop.
4. Authenticate and start building.

### **Option B: Manual connection**
1. Install the required Databricks driver (check the Tableau version's requirement).
2. In Tableau, go to **Connect → More → Databricks**.
3. Enter Server Hostname, HTTP Path and authentication details.
4. Choose catalog, schema and table.

### **Live vs Extract (Tableau's version of Import/DirectQuery)**

| Feature         | Live Connection                | Extract (.hyper)                 |
| --------------- | ------------------------------ | -------------------------------- |
| Data location   | Queried from Databricks        | Copied into Tableau              |
| Freshness       | Real-time                      | Depends on refresh schedule      |
| Performance     | Depends on warehouse           | Fast                             |
| Databricks cost | Higher (more queries)          | Lower                            |

## **6. Authentication Options**

| Method                              | Used for                         | Notes                                              |
| ----------------------------------- | -------------------------------- | -------------------------------------------------- |
| OAuth (user-to-machine, U2M)        | Individual analysts              | Browser sign-in, no token handling, recommended    |
| Personal Access Token (PAT)         | Quick testing, older setups      | Easy but long-lived tokens are a security risk     |
| OAuth (machine-to-machine, M2M)     | Scheduled refreshes, automation  | Uses a **service principal**, recommended for prod |

**Interview answer:**

"For production dashboards and scheduled refreshes I use a service principal with OAuth M2M, so reports do not depend on one person's account or an expiring personal token. For individual analysts I prefer OAuth sign-in instead of PATs."

### **What access does the user need?**
- `CAN USE` on the SQL Warehouse
- `USE CATALOG`, `USE SCHEMA` and `SELECT` on the data (see Part 2)

## **7. Performance Best Practices**

| Practice                        | Why it helps                                                        |
| ------------------------------- | ------------------------------------------------------------------- |
| Build a Gold reporting layer    | BI tools should read pre-aggregated, clean tables, not raw data     |
| Use materialized views          | Pre-computes expensive aggregations                                 |
| Use liquid clustering           | Speeds up filters on common dashboard columns (newer alternative to Z-Ordering) |
| Use Serverless SQL Warehouse    | Fast startup, handles concurrency                                   |
| Select only needed columns      | Less data scanned and transferred                                   |
| Use Import / Extract when possible | Reduces repeated queries on the warehouse                        |
| Separate dev and prod warehouses | Heavy dev queries do not slow production dashboards                 |
| Use auto-stop                   | Avoids paying for idle compute                                      |

## **8. Alternative: Databricks AI/BI Dashboards**
Databricks has its own built-in dashboarding tool (AI/BI Dashboards, and Genie for natural-language questions).

| Feature         | Power BI / Tableau                | Databricks AI/BI Dashboards          |
| --------------- | --------------------------------- | ------------------------------------ |
| Where it runs   | Separate BI tool                  | Inside Databricks                    |
| Data movement   | Connector / driver needed         | None, native                         |
| Governance      | Needs careful identity setup      | Uses Unity Catalog directly          |
| Best for        | Existing enterprise BI standard   | Quick dashboards close to the data   |

## **9. Troubleshooting**

| Issue                          | Likely cause and fix                                                     |
| ------------------------------ | ------------------------------------------------------------------------ |
| Authentication error           | Token expired or revoked; re-sign in with OAuth or regenerate the token  |
| No tables visible              | Missing `USE CATALOG` / `USE SCHEMA` / `SELECT`                          |
| Connection timeout             | Wrong HTTP Path or hostname; warehouse stopped or network blocked        |
| Slow first query               | Warehouse was stopped and is starting (cold start); use Serverless       |
| Dashboard slow with many users | Increase max clusters on the warehouse for concurrency                   |
| Single query slow              | Increase warehouse size or optimize the table / use a materialized view  |
| Driver error in Tableau        | Wrong or outdated driver; install the version Tableau requires           |

## **10. Quick Interview Revision**

| # | Interview Question                                      | One-Line Answer                                                                                         |
| - | ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| 1 | What do BI tools connect to in Databricks?              | A SQL Warehouse, using the Databricks ODBC/JDBC driver or a native connector.                           |
| 2 | What details are needed to connect?                     | Server hostname, HTTP path, port 443, and an authentication method.                                     |
| 3 | Why SQL Warehouse instead of a cluster?                 | It is optimized for SQL and BI, scales for concurrency, and has auto-stop for cost control.              |
| 4 | Which warehouse type is best for BI?                    | Serverless, because of fast startup and automatic scaling.                                              |
| 5 | Import vs DirectQuery?                                  | Import copies data into Power BI for speed; DirectQuery queries Databricks live for freshness and scale. |
| 6 | Live vs Extract in Tableau?                             | Live queries Databricks in real time; Extract caches data in Tableau for speed.                         |
| 7 | How do you authenticate scheduled refreshes?            | Use a service principal with OAuth M2M instead of a personal token.                                     |
| 8 | Warehouse size vs number of clusters?                   | Size makes single queries faster; more clusters support more concurrent users.                          |
| 9 | What is Partner Connect?                                | A guided UI in Databricks that sets up the connection to BI tools with pre-filled details.              |
| 10 | What permissions does a BI user need?                  | `CAN USE` on the warehouse plus `USE CATALOG`, `USE SCHEMA` and `SELECT` on the data.                   |