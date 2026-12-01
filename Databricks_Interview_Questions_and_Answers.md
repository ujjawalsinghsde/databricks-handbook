# Databricks Interview Questions and Answers

## Basic to Advanced | Senior Data Engineering, Analytics, and Platform Roles

This standalone guide turns the topics in the Databricks notes into interview questions with speakable answers. Each answer starts with the core idea, then adds a practical example and likely follow-up. Product names and feature availability change; verify cloud-specific details for a real implementation.

## How to use this guide

- Learn the **first sentence** of each answer as the direct response.
- Add the **example** to show that you can apply it.
- Use the **follow-up** to explain trade-offs, correctness, security, or operations.
- For design questions, state assumptions before proposing a solution.

## Contents

1. [Fundamentals and architecture](#1-fundamentals-and-architecture)
2. [Spark internals and execution](#2-spark-internals-and-execution)
3. [Delta Lake and lakehouse tables](#3-delta-lake-and-lakehouse-tables)
4. [Ingestion and medallion architecture](#4-ingestion-and-medallion-architecture)
5. [Streaming, CDC, and SCD](#5-streaming-cdc-and-scd)
6. [Lakeflow Pipelines and Jobs](#6-lakeflow-pipelines-and-jobs)
7. [Performance, Photon, and cost](#7-performance-photon-and-cost)
8. [Unity Catalog and governance](#8-unity-catalog-and-governance)
9. [Security](#9-security)
10. [Databricks SQL and BI](#10-databricks-sql-and-bi)
11. [Testing, deployment, and platform tools](#11-testing-deployment-and-platform-tools)
12. [Reliability, monitoring, and disaster recovery](#12-reliability-monitoring-and-disaster-recovery)
13. [Scenario questions](#13-scenario-questions)
14. [Rapid revision](#14-rapid-revision)

---

## 1. Fundamentals and architecture

### Q1. What is Databricks?

**Answer:** Databricks is a managed data and AI platform built around Apache Spark and open data formats. It brings together distributed data processing, SQL analytics, orchestration, governance, and collaborative development. Durable data usually stays in cloud object storage while compute reads and processes it.

**Example:** A pipeline can land files in cloud storage, transform them into Delta tables with Spark, schedule the work as a job, and govern access through Unity Catalog.

**Follow-up:** Databricks is not just a Spark cluster. Its workspace and services operate compute and data assets, while storage and compute can scale independently.

### Q2. What is a lakehouse, and how does it differ from a data lake or warehouse?

**Answer:** A data lake stores flexible raw files cheaply; a warehouse provides structured, governed analytics; a lakehouse aims to support both data engineering and analytics on open storage with reliable table semantics.

**Example:** Keep raw clickstream files in Bronze, create validated Delta tables in Silver, and expose business aggregates in Gold to both Spark jobs and SQL dashboards.

**Follow-up:** A lakehouse does not remove the need for modeling, governance, or workload management. Delta Lake commonly supplies transaction and table behavior over object storage.

### Q3. Explain the control plane and data plane.

**Answer:** The control plane manages workspace services, APIs, configuration, and orchestration. The data plane runs compute and accesses data in the customer cloud environment, according to the deployment model.

**Example:** A job is configured and monitored through Databricks services, while its workers read a governed table stored in the customer’s cloud account.

**Follow-up:** Exact networking and data-plane deployment differ across cloud and workspace models. Private connectivity and firewall controls complement identity and data permissions; neither replaces the other.

### Q4. What is the role of a Databricks workspace?

**Answer:** A workspace is a collaboration and administration boundary for assets such as notebooks, jobs, SQL queries, and dashboards. It is not generally the durable storage location for all business data.

**Example:** Development and production can use separate workspaces while sharing a centrally governed catalog, with workspace bindings restricting which workspaces can access selected catalogs.

**Follow-up:** A workspace boundary alone is not a complete data authorization model; use Unity Catalog privileges and identity groups as well.

### Q5. What is the difference between a cluster and a SQL warehouse?

**Answer:** A cluster is Spark compute used for data engineering, notebooks, and supported workloads. A SQL warehouse is managed compute optimized for SQL queries, dashboards, and BI concurrency.

**Example:** Run a scheduled PySpark transformation on job compute and serve analysts from a SQL warehouse.

**Follow-up:** Choose based on workload, isolation, latency, concurrency, security, and cost. Serverless/classic options and features vary by cloud and account configuration.

### Q6. What is the difference between job compute and all-purpose compute?

**Answer:** Job compute is provisioned for a workload and is typically terminated after it finishes; all-purpose compute is intended for interactive development and may be shared or kept running.

**Example:** A nightly production ETL uses job compute; an engineer debugging a notebook uses an interactive cluster.

**Follow-up:** Ephemeral job compute improves workload isolation and reduces idle spend. Production execution should use a durable service principal, not a developer’s personal identity.

### Q7. What is the medallion architecture?

**Answer:** Medallion architecture organizes data by quality and purpose: Bronze preserves source data, Silver validates and conforms it, and Gold presents business-ready models or aggregates.

**Example:** Raw order JSON → parsed, deduplicated order records → daily revenue by product and region.

**Follow-up:** It is a design pattern, not a mandatory number of physical copies. Each layer adds storage and maintenance, so keep only layers that provide replayability, reuse, or clear data contracts.

### Q8. What is DBFS, and should I use it for production data?

**Answer:** DBFS is a Databricks filesystem abstraction with legacy and compatibility uses. For governed production data, prefer Unity Catalog tables and volumes or cloud paths accessed through governed external locations.

**Example:** Store a model input file in a Unity Catalog volume rather than relying on a workspace-local path.

**Follow-up:** Do not assume DBFS root or mount patterns are available or recommended in every modern deployment. `dbutils.fs` and `%fs` are utilities, not a replacement for governance.

### Q9. What are `dbutils`, magic commands, and widgets?

**Answer:** `dbutils` exposes notebook utilities such as secrets, widgets, and supported filesystem operations. Magic commands such as `%sql` and `%python` switch notebook languages or invoke notebook features. Widgets provide parameter inputs.

**Example:** A job passes `run_date` to a notebook widget, and the notebook uses that value to process a bounded date range.

**Follow-up:** Keep reusable business logic in tested Python/SQL modules rather than relying on long, interactive notebook chains. Never print secret values.

---

## 2. Spark internals and execution

### Q10. How does Spark execute a DataFrame query?

**Answer:** Spark builds a logical plan from transformations, optimizes it, creates a physical plan, then runs jobs as stages and tasks across executors. An action such as `count()` or `write` triggers execution.

**Example:** `filter().select().groupBy().count()` builds a plan; Spark can push the filter and projection closer to the scan before running it.

**Follow-up:** Inspect the plan with `explain("formatted")` and runtime behavior in the Spark UI/query profile. Source code alone does not show the final execution strategy.

### Q11. What are driver, executor, task, stage, and job?

**Answer:** The driver coordinates a Spark application and builds/schedules work. Executors run tasks and hold data/cache. A task handles a partition of work; a stage is a set of tasks separated by shuffle boundaries; an action can launch one or more jobs.

**Example:** A join may create scan tasks, shuffle stages, then a join stage.

**Follow-up:** If the driver is overloaded, planning or task scheduling may be slow; if executors spill or fail, investigate memory, data size, skew, and partitioning.

### Q12. What is lazy evaluation?

**Answer:** Spark records transformations as a plan and delays executing them until an action requires a result. This gives Spark a chance to optimize the whole plan.

**Example:** `df.filter(...).select(...)` usually does not read data until `display`, `count`, or `write` runs.

**Follow-up:** Repeated actions can recompute the same lineage unless results are persisted or the plan can reuse work. Cache only when repeated use justifies the memory/storage cost.

### Q13. What is a shuffle, and why is it expensive?

**Answer:** A shuffle redistributes records between partitions, usually across the network. It can require serialization, network transfer, sorting, and disk spill.

**Example:** `groupBy(customer_id)` or a large join often shuffles records so the same keys meet on the same workers.

**Follow-up:** Reduce unnecessary wide operations and repartitions. Do not remove a needed shuffle at the expense of correctness; use the plan and UI to find its actual cost.

### Q14. What is the difference between a Spark partition and a table partition?

**Answer:** A Spark partition is an execution unit processed by a task. A table partition is a storage organization, often a directory/file layout by column values. One does not map one-to-one to the other.

**Example:** A table can be partitioned by date on storage but read into many Spark execution partitions for parallel processing.

**Follow-up:** Too few execution partitions limit parallelism; too many create scheduling overhead. Too many storage partitions create small directories/files and metadata overhead.

### Q15. What is AQE?

**Answer:** Adaptive Query Execution re-optimizes supported parts of a physical query plan while it runs, using actual shuffle/runtime statistics rather than estimates alone.

**Example:** AQE may coalesce post-shuffle partitions, switch a join strategy when one side is small, or mitigate supported skewed joins.

**Follow-up:** AQE is enabled by default in Databricks runtimes, but it cannot rescue every poor query or missing business key. Check the final plan and metrics before changing settings.

### Q16. What is data skew, and how do you handle it?

**Answer:** Skew occurs when a few keys or partitions have much more data than others, so most tasks finish while a few long tasks hold up the stage.

**Example:** A join on `country` may be skewed if one country accounts for most events.

**Follow-up:** Confirm skew using task input sizes and durations. Options include AQE, broadcasting a genuinely small side, pre-aggregation, salting hot keys, or changing data layout. Salting adds complexity and should be evidence-driven.

### Q17. Repartition versus coalesce?

**Answer:** `repartition` redistributes rows and normally causes a shuffle; it can increase or decrease partitions. `coalesce` commonly reduces partition count with less data movement, but may leave uneven partitions.

**Example:** Repartition by a join key only if the distribution helps a measured downstream operation; coalesce after filtering when fewer output files are desired and balance remains acceptable.

**Follow-up:** Avoid using either reflexively. Compare stage count, task sizes, output file sizes, and downstream cost.

### Q18. What do cache, persist, and checkpoint mean?

**Answer:** Cache/persist reuse computed data; checkpoint writes it to a checkpoint location and truncates long lineage. Local checkpoint is faster but not durable in the same way.

**Example:** Persist an expensive feature DataFrame used by several actions. Checkpoint a very long iterative lineage when truncating it is necessary.

**Follow-up:** Caching can cause memory pressure; checkpointing adds I/O. Neither is automatically a performance improvement.

---

## 3. Delta Lake and lakehouse tables

### Q19. What is Delta Lake?

**Answer:** Delta Lake is an open table format and transaction protocol over data files, commonly Parquet. A transaction log records the files and metadata that form each committed table version.

**Example:** A reader sees one consistent snapshot even while another job is writing a new version.

**Follow-up:** Delta adds ACID transactions, schema controls, DML, history/time travel, data skipping, and optionally CDF. Do not edit its files outside the protocol.

### Q20. How does the Delta transaction log work?

**Answer:** Commits in `_delta_log` describe actions such as adding/removing files and changing metadata. Readers reconstruct a snapshot from log commits and checkpoints; writers commit a new version through the transaction protocol.

**Example:** A `DELETE` may mark data files as logically removed and write replacement files, rather than editing a Parquet file in place.

**Follow-up:** Old physical files can remain until retention and `VACUUM` permit cleanup. The log is not a general-purpose backup.

### Q21. What are ACID transactions and optimistic concurrency control in Delta?

**Answer:** ACID means writes are atomic, consistent, isolated according to the table’s concurrency model, and durable after commit. Optimistic concurrency lets writes proceed without locking, then validates conflicts at commit time.

**Example:** Two jobs updating overlapping data may cause one commit to fail and need a safe retry; independent changes may proceed depending on table features and operation.

**Follow-up:** Do not retry blindly if the second attempt can duplicate external side effects. Make writes idempotent and understand the relevant isolation/concurrency behavior.

### Q22. Managed versus external Delta table?

**Answer:** With a managed table, the catalog manages the table’s storage lifecycle. An external table registers data at a separately managed location; dropping the registration generally does not delete the files.

**Example:** Use managed tables for domain-owned curated data; external tables when an independent storage process owns lifecycle or interoperability requirements.

**Follow-up:** Verify exact drop behavior, permissions, and storage ownership before cleanup. In Unity Catalog, access cloud paths through governed storage credentials/external locations.

### Q23. What is schema enforcement? What is schema evolution?

**Answer:** Enforcement rejects writes that do not match the table schema. Evolution deliberately accepts supported changes, such as adding a column, under configured rules.

**Example:** A new optional `campaign_id` may be added after compatibility review; an unexpected string replacing a numeric amount should be quarantined or rejected.

**Follow-up:** A technically successful schema evolution can still break downstream contracts. Use explicit columns, validate consumers, and control migrations.

### Q24. Explain `MERGE` and its common pitfalls.

**Answer:** `MERGE` matches source rows to target rows and can update, insert, or delete based on conditions. It is useful for upserts and CDC.

**Example:** Match orders by `order_id`; update changed records and insert new keys.

**Follow-up:** Deduplicate the source to one deterministic change per key, define ordering, handle deletes, and filter the source to the intended range. Multiple source matches for one target can make results ambiguous. Large merges can scan many files; inspect the plan and metrics.

### Q25. What are Delta history and time travel?

**Answer:** History lists table commits and operation metrics. Time travel reads a prior version by version number or timestamp while required log and data files remain available.

**Example:** Compare yesterday’s table version to today’s to investigate a bad batch.

**Follow-up:** `RESTORE` creates a new commit based on an older snapshot; it does not erase the intervening commits. Time travel is bounded by retention and is not a substitute for a backup.

### Q26. What does `VACUUM` do?

**Answer:** `VACUUM` removes eligible unreferenced data files older than the retention threshold, reclaiming storage. Once removed, old table versions that need those files cannot be read or restored.

**Example:** Before reducing retention, account for rollback needs, long readers, and streaming consumers.

**Follow-up:** Log retention and deleted-file retention are different. Do not bypass the retention safety check casually; size retention to recovery and compliance needs.

### Q27. `OPTIMIZE`, Z-Ordering, partitioning, and liquid clustering—how do they differ?

**Answer:** `OPTIMIZE` compacts files. Z-Ordering colocates values to improve file skipping on suitable filters. Partitioning physically separates data by selected columns. Liquid clustering is an adaptive clustering layout for supported tables/workloads.

**Example:** For a large events table often filtered by customer and date, compare clustering and data skipping on those predicates; compact small files when metadata/file overhead is high.

**Follow-up:** Choose from actual query patterns and table size. High-cardinality partitions or over-maintenance can make performance/cost worse. Validate current feature support and avoid treating these methods as interchangeable.

### Q28. What is Delta Change Data Feed?

**Answer:** CDF exposes row-level changes committed to a Delta table, including change type and commit metadata, so downstream consumers can process only changed rows.

**Example:** Upsert CDF inserts and update post-images into a downstream customer table and apply delete events as deletes/tombstones.

**Follow-up:** Enable it before changes you need; it does not capture out-of-protocol file edits. Track last processed version, retain enough history, and make replays safe.

### Q29. How do you convert Parquet files to Delta?

**Answer:** Establish a valid Delta transaction log over the existing files using a supported conversion process, then register the table in the catalog if needed.

**Example:** Convert a stable Parquet location, validate schema/counts, then register it as a governed table.

**Follow-up:** A table declaration alone does not create a Delta log. Confirm no external process continues changing files outside Delta and verify location ownership.

---

## 4. Ingestion and medallion architecture

### Q30. How do you choose batch versus streaming?

**Answer:** Choose based on freshness SLA, source capabilities, volume, operational complexity, and cost. Batch is simpler when hourly/daily latency is acceptable; streaming is useful when continuous or frequent incremental processing is required.

**Example:** Daily finance reconciliation can be batch; fraud-event enrichment may need low-latency streaming.

**Follow-up:** Available-now micro-batches can be a useful middle ground: process current data incrementally, then stop until the next scheduled run.

### Q31. What is Auto Loader?

**Answer:** Auto Loader is a Structured Streaming source (`cloudFiles`) that incrementally discovers and ingests new files from supported cloud storage and volumes.

**Example:** Ingest incoming JSON order files, track progress in a checkpoint, and write parsed records to a Bronze Delta table.

**Follow-up:** Use a durable checkpoint and appropriate schema tracking. In Lakeflow pipelines, some checkpoint/schema management is automatic. Keep a separate checkpoint for each ingestion workload/source.

### Q32. How does Auto Loader handle schema changes?

**Answer:** It can infer and track schema and support configured evolution modes. Depending on configuration, a new column may update schema and cause the stream to stop so it can restart, be rescued into a column, or fail pending an explicit schema update.

**Example:** Allow new optional columns, rescue type mismatches, and alert/restart the job after schema evolution.

**Follow-up:** Do not let inferred schema changes silently redefine business meaning. Validate compatibility and route unexpected fields for review. The schema location and checkpoint carry different state.

### Q33. What is a multiplex Bronze table?

**Answer:** It is a common raw landing table holding multiple related record types, typically with a type/routing field, raw payload, and source metadata. Downstream streams filter each type into a dedicated Silver target.

**Example:** Customer, order, and payment events land together but are routed separately downstream.

**Follow-up:** It simplifies ingestion but can couple throughput, schema, and failure domains. Split workloads when isolation, retention, or SLA requires it.

### Q34. How do you enforce data quality?

**Answer:** Define explicit checks for completeness, validity, uniqueness, referential integrity, freshness, and reconciliation. Decide whether bad rows are measured, dropped, quarantined, or should fail the pipeline.

**Example:** A missing order ID fails the upsert pipeline; a malformed optional address is quarantined with its source and reason.

**Follow-up:** Keep rejected-row metrics and reasons. A successful job can still be bad if freshness, counts, or business totals are wrong.

### Q35. View versus materialized view versus streaming table?

**Answer:** A view stores logic and computes from sources at query time. A materialized view stores query results and refreshes them. A streaming table incrementally processes arriving input and retains progress.

**Example:** Use a view for lightweight logic, materialized results for repeated expensive aggregates, and a streaming table for incremental arrival processing.

**Follow-up:** Check freshness, supported source patterns, refresh behavior, and cost; don’t assume one object always recomputes fully or incrementally.

---

## 5. Streaming, CDC, and SCD

### Q36. What does a streaming checkpoint store?

**Answer:** A checkpoint stores query progress and, for stateful operations, state needed to resume. It is part of the query’s recovery identity.

**Example:** After a failure, restarting with the same compatible query and checkpoint resumes from saved source progress.

**Follow-up:** Give each query a dedicated durable path. Deleting or reusing a checkpoint can cause replay or state loss; incompatible logic changes may require a new checkpoint and controlled rebuild.

### Q37. What is event time versus processing time? What is a watermark?

**Answer:** Event time is when an event happened in the business world; processing time is when the system handled it. A watermark bounds how long state is kept to accept late event-time data.

**Example:** A device uploads yesterday’s sensor readings after reconnecting; the watermark controls whether they still count in yesterday’s window.

**Follow-up:** Longer watermarks include more late records but require more state. Define a late-data path or correction/backfill policy for records beyond the bound.

### Q38. How do stream-static and stream-stream joins differ?

**Answer:** Stream-static joins enrich a stream using a static/current snapshot. Stream-stream joins match two changing inputs and retain unmatched state, so they need event-time bounds and watermarks.

**Example:** Join clicks to a product dimension (stream-static); match orders and payments arriving independently (stream-stream).

**Follow-up:** A static dimension change does not automatically rewrite previously emitted results. For stream-stream joins, monitor state size and late data.

### Q39. How do you deduplicate a stream?

**Answer:** Use a stable event/business key and, for bounded state, a watermark that reflects the maximum duplicate delay you can accept.

**Example:** Deduplicate order events by `order_id` and event version within a defined lateness period.

**Follow-up:** A duplicate arriving after the state horizon may not be caught. A payload hash can detect identical content but is not a substitute for a sound business key.

### Q40. What is CDC and what makes a CDC pipeline correct?

**Answer:** Change Data Capture delivers source inserts, updates, and deletes. Correctness requires stable keys, deterministic ordering, initial snapshot boundary, delete/partial-update semantics, replay-safe progress, and reconciliation.

**Example:** Order customer changes by source LSN, retain the greatest LSN per order, then merge updates/deletes into the current-state target.

**Follow-up:** A timestamp alone may tie or arrive late; use a source sequence plus tie-breaker. Clarify if null means “set null” versus “not supplied.”

### Q41. What are SCD Types 1, 2, and 3?

**Answer:** Type 1 overwrites values; Type 2 keeps a version history with effective dates; Type 3 keeps a limited prior value in extra columns.

**Example:** For a region change, Type 1 shows only the current region; Type 2 lets a historical sales report use the region valid on the sale date.

**Follow-up:** In Type 2, enforce one current row per business key and use half-open time intervals (`from <= t < to`) to avoid overlaps. Use Type 3 only when limited history is enough.

### Q42. What is AUTO CDC?

**Answer:** Lakeflow Pipelines AUTO CDC manages common change-feed application patterns, including maintaining current-state or historical dimensions, when supplied with correct keys and sequencing semantics.

**Example:** Apply ordered customer changes to a Type 2 dimension with effective start/end times.

**Follow-up:** The feature does not decide the business meaning of sequence fields, deletes, partial updates, or nulls. If only periodic snapshots exist, snapshot CDC cannot infer unobserved intermediate changes.

### Q43. How do you recover a stream that has been stopped for hours?

**Answer:** First inspect the error, checkpoint/offset, source retention, state, and backlog. If the query is compatible and input is retained, restart from its existing checkpoint and monitor catch-up.

**Example:** Scale capacity only after checking whether processing is slow due to a skewed transformation or source throttling.

**Follow-up:** If checkpoint state is invalid or logic is incompatible, replay into a separate target, validate, and switch consumers. Don’t delete the checkpoint first.

---

## 6. Lakeflow Pipelines and Jobs

### Q44. What are Lakeflow Pipelines and how do they relate to DLT?

**Answer:** Apache Spark Declarative Pipelines let developers declare datasets and dependencies while the engine plans execution. Databricks Lakeflow Pipelines add managed updates, expectations, event logs, and CDC features. Older materials often call this Delta Live Tables (DLT).

**Example:** Declare a streaming Bronze source and dependent Silver/Gold datasets; the pipeline engine coordinates their updates.

**Follow-up:** Use a declarative pipeline for related dataset creation/refresh. Use Jobs for general workflows that coordinate broader tasks or external systems.

### Q45. What is a Lakeflow Job?

**Answer:** A job is a workflow DAG of tasks such as notebooks, Python, SQL, pipelines, and supported task types. Dependencies define order; independent tasks may run in parallel.

**Example:** Ingest → clean → build sales summary, while an independent customer-dimension update runs alongside the summary step.

**Follow-up:** Configure service identity, compute, parameters, retries, timeout, concurrency, notifications, permissions, and schedule. Split tasks to make failure ownership and repair clear.

### Q46. What is the difference between retry and repair run?

**Answer:** A retry automatically repeats a failed task according to policy; repair reruns selected unsuccessful tasks from an existing multi-task job run while preserving successful task results where applicable.

**Example:** Retry a transient cluster startup failure; repair a failed downstream aggregate after fixing its code.

**Follow-up:** Neither makes a task idempotent. If a task appended partial output before failure, repair can duplicate it. Use overwrite-by-range or keyed merge and inspect task side effects first.

### Q47. How do you design a safe backfill?

**Answer:** Parameterize date/source ranges, make writes idempotent, bound concurrency, estimate source and compute impact, and validate outputs after the run.

**Example:** Reprocess missing dates by replacing only those date partitions, then compare row counts and revenue totals.

**Follow-up:** Protect production source systems and daily jobs from overload. A pipeline-specific historical append-once flow may differ from a normal job backfill.

### Q48. Why is idempotency important in jobs?

**Answer:** A task may write data and then fail before acknowledging success, so a retry can execute it again. Idempotency ensures repetition with the same input leaves one correct result.

**Example:** Merge by stable event ID rather than blindly appending events on each retry.

**Follow-up:** External API calls and notifications may need idempotency keys or deduplication too; Delta transactions alone do not make every side effect exactly-once.

---

## 7. Performance, Photon, and cost

### Q49. How do you investigate a slow Databricks job?

**Answer:** I establish a baseline, inspect Spark UI/query profile and the physical plan, identify the slowest stage or scan, and then make one evidence-based change. I compare output correctness, runtime, data scanned, shuffle, and cost.

**Example:** If one task runs much longer and reads far more data, investigate key skew or partition imbalance before adding workers.

**Follow-up:** Check input changes, failed retries, spill, I/O waits, file counts, and query concurrency. More compute can hide but not fix inefficient work.

### Q50. What are the highest-value query optimizations?

**Answer:** Read less data, move filters/projections early, prefer built-in expressions, avoid redundant actions and global operations, and optimize joins/layout based on the actual plan.

**Example:** Select only `order_id`, `event_date`, and `amount` before aggregating, rather than reading dozens of unused columns.

**Follow-up:** Avoid Python UDFs when built-ins can express the logic because opaque UDFs add serialization and restrict optimizer visibility. Validate semantics before replacing logic.

### Q51. What is a broadcast join?

**Answer:** Spark sends a sufficiently small table to workers so the large side can join locally without shuffling both sides by key.

**Example:** Broadcast a small product dimension when joining it to billions of click events.

**Follow-up:** Confirm actual size after filtering and memory capacity. Broadcasting an unexpectedly large side can cause executor memory pressure. Inspect the chosen plan first.

### Q52. What is Photon?

**Answer:** Photon is Databricks’ native vectorized query engine. For supported operations, it executes SQL/DataFrame work in columnar batches using a native runtime while Spark’s optimizer still plans the query.

**Example:** Large Delta scans, joins, aggregations, and writes may run faster with Photon without changing Spark SQL/DataFrame code.

**Follow-up:** Benefits depend on workload and supported operators; UDFs, RDD/Dataset APIs, and stateful streaming are limitations in current documentation. Unsupported portions can fall back to Spark. Verify actual Photon usage in the query profile/Spark UI and benchmark both performance and cost. Sub-second/planning-dominated queries may see little gain.

### Q53. What is partition pruning? What is data skipping?

**Answer:** Partition pruning skips storage partitions that cannot match a filter. Data skipping uses file statistics to skip files whose value ranges cannot match.

**Example:** A date filter skips other date partitions; file min/max statistics can skip files with no matching customer ID range.

**Follow-up:** Good filter predicates and layout/statistics matter. Partitioning by high-cardinality values can create too many tiny partitions.

### Q54. How do you tune a Delta table for a workload?

**Answer:** Start from table size, write pattern, and common selective predicates; inspect file size/count and query scan metrics; then choose compaction and layout methods that improve those queries.

**Example:** Compact a table with thousands of tiny files; cluster based on common selective filters if supported and beneficial.

**Follow-up:** Compare maintenance cost with read improvement. Avoid maintaining Z-Order/clustering columns no query uses. Consider predictive optimization for eligible managed tables.

### Q55. How do you optimize a large `MERGE`?

**Answer:** Deduplicate and filter the source to the true change range, ensure keys are well distributed, reduce target scanning where logically safe, and inspect file-level effects.

**Example:** Process only the latest CDC versions for the affected date/key range rather than repeatedly merging a full source snapshot.

**Follow-up:** Photon can enable supported dynamic file pruning features; still measure files scanned/touched, shuffle, and correctness. Layout should reflect merge predicates.

### Q56. How do you control Databricks cost?

**Answer:** Reduce unnecessary data processing first, right-size compute, use job compute for scheduled jobs, auto-stop interactive/SQL resources, set appropriate scaling/concurrency, and attribute usage to teams/workloads.

**Example:** Replace a nightly full reload with reliable incremental CDC and terminate compute after completion.

**Follow-up:** Measure cost per successful pipeline or business unit, not only utilization. Watch that aggressive scaling or tiny warehouses do not violate latency SLAs.

### Q57. When should you cache a DataFrame?

**Answer:** Cache when an expensive result is reused across multiple actions and the saved recomputation exceeds the storage and memory cost.

**Example:** Reuse a filtered dimension in several downstream calculations in the same application.

**Follow-up:** Don’t cache data used once or data too large for available memory. Unpersist when finished and compare the full workload.

---

## 8. Unity Catalog and governance

### Q58. What is Unity Catalog?

**Answer:** Unity Catalog is Databricks’ centralized governance layer for data and AI assets across workspaces. It manages object permissions, ownership, discovery, lineage, and governed storage access.

**Example:** Organize assets as `prod_sales.orders` and grant analysts read access through a group.

**Follow-up:** The hierarchy is metastore → catalog → schema → object. Workspace/catalog bindings can restrict where catalogs are usable.

### Q59. What privileges are needed to read a Unity Catalog table?

**Answer:** Usually the principal needs `USE CATALOG` on the parent catalog, `USE SCHEMA` on the schema, and `SELECT` on the table/view. The usage privileges alone do not grant data read access.

**Example:** Grant a BI group `USE CATALOG`, `USE SCHEMA`, and `SELECT` on curated reporting views.

**Follow-up:** Grant through groups, review inherited access and ownership, and grant only the minimum required. Some privileges/features are object- and feature-specific.

### Q60. What are storage credentials and external locations?

**Answer:** A storage credential represents governed cloud identity access; an external location binds that credential to a cloud storage path and governs operations on it.

**Example:** A pipeline service principal gets read/write permission to an approved landing external location but not the entire cloud bucket.

**Follow-up:** Cloud IAM and Unity Catalog privileges both matter. Prefer table/volume access to bypassing governance with direct paths.

### Q61. How do row filters and column masks work?

**Answer:** Row filters limit which records a user can see; column masks alter or hide sensitive values based on policy. They can enforce fine-grained access at query time.

**Example:** Regional managers see rows for their assigned region; analysts see a masked customer email.

**Follow-up:** Use centralized group or mapping-based policies where possible, test representative identities, and understand query support/performance implications. Dynamic views are another approach but can become complex at scale.

### Q62. What are lineage and audit logs used for?

**Answer:** Lineage helps trace upstream/downstream dependencies and assess change impact. Audit logs help investigate access and administrative activity.

**Example:** Before changing a Silver schema, inspect downstream Gold tables and dashboards; after a suspected exposure, review access events.

**Follow-up:** Neither replaces data validation or regular access reviews. Confirm expected logging/retention and cloud/account configuration.

### Q63. What is Delta Sharing?

**Answer:** Delta Sharing provides governed data sharing with recipients without requiring the provider to copy data into each recipient’s environment in the traditional way.

**Example:** A provider grants a partner access to selected tables in a share and can revoke that access centrally.

**Follow-up:** Explain recipient authentication model, scope, revocation, audit, and cost. Sharing does not eliminate classification and approval requirements.

---

## 9. Security

### Q64. How do you secure a production Databricks workload?

**Answer:** Combine least-privilege identity, Unity Catalog permissions, governed cloud storage access, secret management, network controls, and audit/monitoring. Separate developer and production identities and environments.

**Example:** CI deploys with a deployment service principal; the job runs as a separate production principal with only required table and external-location grants.

**Follow-up:** Security is layered: network access does not replace data authorization; a catalog grant does not replace cloud storage controls.

### Q65. How should secrets be managed?

**Answer:** Store credentials in a managed secret scope/service, grant access narrowly, use them at runtime, and avoid exposing them in source, parameters, notebooks, or logs.

**Example:** A job retrieves an API credential through a secret reference under its run identity.

**Follow-up:** Prefer short-lived OAuth/service-principal credentials where supported. Rotate secrets and check that error handling does not print values.

### Q66. Why use service principals instead of personal access tokens for automation?

**Answer:** A service principal is a durable machine identity whose permissions and lifecycle are independent of an employee. A personal token is tied to a person and can break automation when the person leaves or rotates credentials.

**Example:** CI authenticates with OAuth machine-to-machine credentials stored in protected CI secrets.

**Follow-up:** Scope its permissions narrowly, separate deploy and run identities when appropriate, and rotate credentials through a managed process.

### Q67. What does least privilege mean in practice?

**Answer:** Grant each user/group/service only the permissions needed for its task, at the narrowest useful scope, and review them regularly.

**Example:** A dashboard group gets `SELECT` on Gold views; only the pipeline identity gets `MODIFY` on Silver/Gold targets.

**Follow-up:** Account for inherited permissions, ownership, workspace bindings, cloud IAM, and external locations; table grants alone may not explain effective access.

---

## 10. Databricks SQL and BI

### Q68. What are the main Databricks SQL components?

**Answer:** SQL warehouses provide compute; the query editor and saved queries author SQL; dashboards visualize results; alerts evaluate conditions; query history and data explorer aid operations/discovery. Views, functions, and materialized views support reusable modeling.

**Example:** A saved revenue query feeds a dashboard and an alert for an unusual daily drop.

**Follow-up:** Assign durable owners and grant least privilege to both warehouse and data objects.

### Q69. How do you choose SQL warehouse settings?

**Answer:** Match size and scaling to query latency, concurrency, and workload; set auto-stop to limit idle spend; tag and permission resources deliberately.

**Example:** A dashboard with many concurrent readers may need more concurrency capacity than an analyst’s occasional ad hoc query.

**Follow-up:** Benchmark representative queries and queue times. Serverless/pro/classic availability differs by cloud and configuration.

### Q70. Import versus DirectQuery/Live in Power BI or Tableau?

**Answer:** Import/extract copies data into the BI platform and serves from that copy, often with periodic refresh. DirectQuery/live sends queries to Databricks at interaction time, giving fresher results but relying on warehouse/model performance.

**Example:** Import a stable small dashboard dataset; use DirectQuery when freshness is important and the model/query workload is manageable.

**Follow-up:** Consider freshness, concurrency, warehouse cost, BI refresh policies, and user experience. BI users still need warehouse and Unity Catalog access.

### Q71. How would you build a useful SQL alert?

**Answer:** Save a query that returns the metric, define a precise threshold and schedule, test empty/null results, and route notifications to an owner who can act.

**Example:** Alert if inventory below reorder point for two consecutive evaluations.

**Follow-up:** Alerts are evaluated on schedules and may have permissions/ownership requirements. Avoid noisy conditions with no operational action.

---

## 11. Testing, deployment, and platform tools

### Q72. How do you test Databricks code?

**Answer:** Keep transformations in importable modules and use unit tests, integration jobs, end-to-end tests, and data-quality/reconciliation checks.

**Example:** Unit-test a PySpark customer-cleaning function with duplicate and null cases; integration-test the Silver-to-Gold job in development.

**Follow-up:** Include empty inputs, reruns, late events, schema changes, deletes, and realistic edge conditions. Notebook-only testing is hard to automate and reuse.

### Q73. What are Declarative Automation Bundles (Asset Bundles)?

**Answer:** Bundles define deployable Databricks resources—such as jobs and pipelines—as code and use targets for environment-specific settings, supporting repeatable deployment.

**Example:** Validate and deploy the same job definition to dev and production with different workspace hosts and run identities.

**Follow-up:** Validate schema and CLI version, test in lower environments, protect production deployment, and keep secrets outside the bundle source.

### Q74. Describe a CI/CD flow for Databricks.

**Answer:** A pull request runs code checks, unit tests, and bundle validation. After review/merge, CI deploys to a lower environment, runs integration checks, then promotes to production using a service principal.

**Example:** GitHub Actions runs pytest and `databricks bundle validate`, deploys dev, then deploys prod after approval.

**Follow-up:** Use protected secrets, branch protection, environment-specific targets, monitoring, and a rollback plan. Reverting code does not automatically undo data changes.

### Q75. How do Git folders differ from deployment?

**Answer:** Git folders connect workspace development to a Git provider. They are useful for collaborative authoring, but production resource deployment should be a controlled CI/CD process rather than manual edits or pulls.

**Example:** Engineers work on feature branches; reviewed code deploys through a bundle target.

**Follow-up:** Keep environment configuration in targets, not long-lived environment branches or hardcoded notebook values.

### Q76. When would you use the Databricks CLI or REST API?

**Answer:** Use them to automate or inspect jobs, runs, workspace assets, compute, SQL resources, and other supported platform operations.

**Example:** A deployment pipeline validates and deploys a bundle; an operations script checks job run state and alerts on failure.

**Follow-up:** Prefer declarative bundles for repeatable resource definitions. Use current CLI syntax, service identities, least privilege, safe retries/backoff, and avoid logging credentials.

### Q77. How do you transfer ownership of a job, table, or query?

**Answer:** Transfer ownership to the appropriate team group or service principal, then verify permissions, dependencies, schedules, and run identity.

**Example:** Before an employee leaves, move their production query/alert ownership to a shared operations identity.

**Follow-up:** Ownership is not the same as granting consumers `SELECT`; review both ownership and effective privileges after transfer.

---

## 12. Reliability, monitoring, and disaster recovery

### Q78. What should you monitor in production?

**Answer:** Monitor business freshness and completeness alongside technical health: job/task failures, duration, retries, backlog, source arrival, data quality, stream lag/state, query latency, storage growth, cost, and access events.

**Example:** Alert when orders are more than 15 minutes behind source, even if the streaming process is technically running.

**Follow-up:** Route alerts to an accountable owner and include enough context to triage. A green job can still produce stale or incomplete data.

### Q79. Explain HA, DR, RPO, and RTO.

**Answer:** High availability (HA) reduces interruption from component failure; disaster recovery (DR) restores service after larger failures. RPO is acceptable data-loss window; RTO is acceptable time to restore service.

**Example:** A low RTO may require a warm secondary environment; a relaxed RTO may allow redeploying from Git and restoring data when needed.

**Follow-up:** A secondary workspace alone is not DR. Include data, catalog/grants, identities, secrets, network config, jobs, and tested cutover/failback.

### Q80. How do you recover from a bad Delta batch?

**Answer:** Stop downstream propagation, identify the bad commit/input range, compare with known-good state, then use a safe restore or targeted recomputation strategy and validate consumers.

**Example:** Restore a table to a known version if safe, or recompute the affected date range from Bronze with corrected logic.

**Follow-up:** Confirm required files remain before relying on time travel; `VACUUM` may have removed them. Restore creates a new version and downstream tables may need rebuilding/reconciliation.

### Q81. How do you prevent cascading pipeline failures?

**Answer:** Define clear task dependencies and data contracts, isolate failure domains where appropriate, validate outputs before publishing, and make consumers resilient to retries and partial progress.

**Example:** Write a staged output, check row counts and schema, then publish or update a current pointer only after validation passes.

**Follow-up:** Retries should target transient failures; quality or schema failures need correction/quarantine. Avoid unbounded retries that amplify load.

---

## 13. Scenario questions

### Q82. Design a daily file ingestion pipeline where files can arrive late.

**Answer:** Use Auto Loader with a durable per-source checkpoint, store source path and business date, and write raw data to Bronze. Validate and deduplicate in Silver. Process late files by idempotently merging or recomputing only affected dates; monitor expected arrival and freshness.

**Follow-up:** Quarantine malformed records, reconcile source/target counts, preserve replayable input, and avoid a full-table overwrite because one date is late.

### Q83. Design customer synchronization from an OLTP database.

**Answer:** Use a supported managed connector or source CDC feed. Establish an initial snapshot boundary, then apply ordered changes by stable key. Handle deletes and partial updates explicitly, checkpoint progress, and merge replay-safely into the target.

**Follow-up:** Choose Type 1 or Type 2 based on whether history is required. Track lag, reconcile keys/counts, and ensure source sequence breaks timestamp ties.

### Q84. A stream is falling behind. What do you do?

**Answer:** Compare arrival and processing rates, identify the slow stage using Spark UI, inspect skew/spill/state growth and source throttling, then apply a targeted fix and estimate catch-up capacity.

**Example:** If one hot key dominates, use a supported skew strategy; if a stateless transformation is simply under-provisioned, scale compute after verifying no logic bottleneck.

**Follow-up:** Protect upstream systems while draining backlog, check checkpoint health and source retention, and alert on business freshness.

### Q85. A schema change broke downstream jobs. How do you respond?

**Answer:** Identify the source change and affected lineage, preserve raw input, quarantine or rescue unexpected shapes, update the contract deliberately, test old and new records, then deploy downstream changes in order.

**Follow-up:** Backfill if needed and validate counts/business metrics. Do not silently coerce a changed business field into a misleading type.

### Q86. A dashboard suddenly costs much more. What do you investigate?

**Answer:** Inspect query history/profile, scan volume, repeated queries, join plan, warehouse concurrency, and recent data/layout changes. Reduce scanned data and repeated computation, optimize serving tables, and tune warehouse scaling to the SLA.

**Follow-up:** Consider materialized results for repeated expensive aggregates. Compare freshness, latency, and cost before/after.

### Q87. A production `MERGE` takes hours. What is your approach?

**Answer:** Inspect the physical plan and file metrics; reduce the source to necessary changes, deduplicate by key/order, check skew, and reduce target scanning only where logically safe.

**Follow-up:** Evaluate file compaction/clustering, dynamic pruning, and incremental CDC. Measure files scanned/touched, shuffle, runtime, cost, and output correctness.

### Q88. How would you separate dev and production access?

**Answer:** Use environment-specific catalogs or governed schemas, workspace bindings where appropriate, group-based grants, separate service principals, and bundle deployment targets. Keep production writes limited to pipeline identities.

**Follow-up:** Test effective access as real identities, audit grants, and do not assume workspace separation alone enforces table permissions.

### Q89. A job failed after writing some output. Is it safe to retry?

**Answer:** Only after inspecting what was written and whether the task is idempotent. If it appended partial output, a retry may duplicate data; repair is not automatically safe.

**Example:** Make the task replace a bounded date range or merge by stable key, then repair the failed task and validate output counts.

**Follow-up:** Also check external side effects, successful upstream outputs, current code/settings, and whether dependent downstream tasks need rerunning.

### Q90. How would you migrate a data warehouse workload to Databricks?

**Answer:** Inventory source schemas, transformations, consumers, SLAs, and security; land data in a replayable raw layer; migrate transformations incrementally; model curated Delta tables; and validate data and performance before cutover.

**Follow-up:** Benchmark representative workloads, plan incremental sync/CDC after initial load, map warehouse permissions to Unity Catalog, and manage rollback/cutover explicitly. Avoid a lift-and-shift that preserves inefficient full reloads without review.

---

## 14. Rapid revision

### Senior design answer checklist

When asked to design a system, cover these points in order:

1. **Requirements:** data volume, latency, correctness, retention, consumers, security, RPO/RTO.
2. **Ingestion:** source capability, snapshot boundary, incremental cursor, deletes, schema evolution, replay.
3. **Model:** keys, event time, medallion/domain layers, data quality, history semantics.
4. **Processing:** batch/stream choice, checkpoint/state, idempotency, late data, concurrency.
5. **Serving:** layout, query/BI interface, freshness, workload isolation.
6. **Governance:** catalog ownership, least privilege, secrets, network, lineage/audit.
7. **Operations:** job graph, retries, monitoring, backfills, recovery, cost.
8. **Trade-offs and proof:** why this fits the SLA; how correctness and improvement are measured.

### Useful one-liners

- **Delta vs Parquet:** Parquet is a file format; Delta adds a transaction log and table protocol over data files.
- **Streaming exactly-once:** State the source/sink/checkpoint assumptions; make each stage replay-safe and reconcile outputs.
- **AQE:** Runtime plan re-optimization based on observed statistics.
- **Photon:** Native vectorized execution for supported operations; benchmark and inspect actual usage.
- **Unity Catalog:** Centralized governance; data access generally needs parent usage privileges plus the object privilege.
- **Watermark:** A policy that bounds late-event acceptance and state retention.
- **SCD 2:** Keep each historical version with a validity interval and one current row per business key.
- **Optimization:** Diagnose first, change one factor, measure runtime/cost/data scanned, and verify correctness.
- **Idempotency:** Re-running the same input does not create a different or duplicated result.
- **DR:** A tested recovery path for data and platform configuration that meets stated RPO/RTO.

### Common weak answers to improve

| Weak answer | Stronger answer |
|---|---|
| “I add more workers when Spark is slow.” | “I locate the bottleneck in the UI/plan, then decide whether the cause is skew, shuffle, I/O, memory, or insufficient parallelism.” |
| “Delta gives exactly-once.” | “Delta provides transactional sink behavior; end-to-end semantics still depend on source progress, checkpointing, replay, and external side effects.” |
| “I use Type 2 for history.” | “I define the business key, ordering field, effective interval convention, delete behavior, and invariant of one current row per key.” |
| “The job retries automatically.” | “I retry transient faults and design writes idempotently because retries can repeat partial side effects.” |
| “Unity Catalog SELECT is enough.” | “The user also needs parent `USE CATALOG` and `USE SCHEMA` privileges and any required cloud/storage access.” |
| “I partition by the query columns.” | “I choose layout from measured size and filters; excessive/high-cardinality partitions can create small-file and metadata overhead.” |

---

## Official references for current behavior

- [Photon overview and supported operations](https://docs.databricks.com/gcp/en/compute/photon)
- [Adaptive Query Execution](https://docs.databricks.com/aws/en/optimizations/aqe)
- [Diagnose performance with the Spark UI](https://docs.databricks.com/aws/en/optimizations/spark-ui-guide)
- [Unity Catalog permissions concepts](https://docs.databricks.com/gcp/en/data-governance/unity-catalog/access-control/permissions-concepts)
- [Unity Catalog privileges reference](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference)
- [Auto Loader overview](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader)
- [Auto Loader schema evolution](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
- [Lakeflow Jobs orchestration](https://docs.databricks.com/aws/en/getting-started/starter-journey/orchestration)
- [Repair Lakeflow Job failures](https://docs.databricks.com/aws/en/jobs/repair-job-failures)
