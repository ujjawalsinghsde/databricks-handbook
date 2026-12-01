# Databricks

## Contents

1. [Platform and architecture](#1-platform-and-architecture)
2. [Delta Lake](#2-delta-lake)
3. [Ingestion and medallion design](#3-ingestion-and-medallion-design)
4. [Streaming, CDC, and dimensions](#4-streaming-cdc-and-dimensions)
5. [Lakeflow pipelines and jobs](#5-lakeflow-pipelines-and-jobs)
6. [Performance and cost](#6-performance-and-cost)
7. [Governance and security](#7-governance-and-security)
8. [SQL, BI, and serving](#8-sql-bi-and-serving)
9. [Testing, deployment, and tooling](#9-testing-deployment-and-tooling)
10. [Reliability and disaster recovery](#10-reliability-and-disaster-recovery)
11. [Production scenarios](#11-production-scenarios)
12. [Interview framework](#12-interview-framework)

---

## 1. Platform and architecture

Databricks is a data and AI platform built around Apache Spark and open data formats. It combines distributed compute, collaborative development, SQL analytics, orchestration, governance, and managed services. **Cloud object storage holds durable data; compute processes it; the control plane manages workspace services; governance controls data access.**

A lakehouse combines the flexible, low-cost storage of a data lake with table reliability and management features often associated with a warehouse. Delta Lake adds transactions and table semantics over object storage; Databricks provides integrated compute, governance, and operational tools. Storage and compute can scale independently.

| System | Strength | Typical limitation |
|---|---|---|
| Data warehouse | Structured, governed analytics | Can be costly or restrictive for varied raw workloads |
| Data lake | Low-cost storage for many data types | Without table management, consistency and schema are difficult |
| Lakehouse | Open storage plus transactional tables and multiple workloads | Requires deliberate governance and operational design |

**Control plane** manages workspace UI/APIs, orchestration, configuration, and services. **Data plane** runs compute and accesses data in the customer cloud environment, depending on deployment model. Network controls (private connectivity, firewalls, IP and egress restrictions) complement identity and data permissions; they do not replace them. Cloud architectures differ, so state assumptions in design answers.

A **workspace** is a collaboration/admin boundary for notebooks, jobs, and SQL assets; it is not the durable data store. Common compute choices are job compute (ephemeral scheduled work), all-purpose compute (interactive development), and SQL warehouses (SQL/BI serving). Serverless options reduce infrastructure management where available. Select compute based on isolation, latency, workload shape, and cost. Production jobs should use durable service identities rather than an employee’s account.

### Spark execution essentials

Spark builds a logical plan, optimizes it, then runs a physical plan as stages and tasks. Transformations are generally lazy; an action triggers execution. A **shuffle** redistributes rows across workers and often costs network, serialization, and disk I/O. Joins, wide aggregations, and global sorts can introduce shuffles. A Spark execution partition is a unit of parallel work; it is different from a table’s storage partition.

Too few execution partitions limit parallelism; too many add scheduling and small-task overhead. Diagnose with Spark UI/query profile and `explain("formatted")`, not guesswork.

## 2. Delta Lake

Delta Lake is a table format and transaction protocol over data files, commonly Parquet. The `_delta_log` records commits and the files/metadata comprising each table version. Readers see a consistent snapshot. Writers use optimistic concurrency control and validate before committing; conflicting writes may need retry or redesign. Never directly edit or delete table files outside the Delta protocol.

Core features include ACID transactions, schema enforcement/evolution, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, history/time travel, data skipping, and optional Change Data Feed (CDF).

### Managed and external tables

- **Managed:** catalog manages metadata and data lifecycle/location. Dropping normally removes the data subject to platform retention/cleanup behavior.
- **External:** catalog registers data at a location whose lifecycle is independently managed. Dropping the registration generally leaves files in place.

Use managed tables for catalog-managed lifecycle; external tables when storage lifecycle/location must be independent. In Unity Catalog, prefer governed tables, volumes, and external locations over ad hoc direct cloud paths. Confirm exact drop semantics before destructive operations.

### DML, schema, and history

```sql
UPDATE main.sales.orders SET status = 'closed' WHERE order_id = 101;
DELETE FROM main.sales.orders WHERE order_id = 101;

MERGE INTO main.sales.orders AS t
USING staging_orders AS s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

`MERGE` supports upserts and CDC, but correctness depends on stable keys and a deduplicated source with one deterministic winning change per target key. Filter to the intended incremental range. For large targets, constrain the scan when semantically safe and measure the plan.

Schema enforcement rejects incompatible writes. Schema evolution can accept changes such as new columns, but a valid table write can still break downstream consumers. Use controlled schema changes, explicit columns, and compatibility checks.

`DESCRIBE HISTORY table` shows commits and operation metrics. Query an old snapshot while its files and log remain available:

```sql
SELECT * FROM main.sales.orders VERSION AS OF 12;
SELECT * FROM main.sales.orders TIMESTAMP AS OF '2026-01-15T10:00:00Z';
```

`RESTORE` creates a new commit that makes an older state current; it does not erase intervening history. Time travel helps debug and reproduce, but is not a backup/DR plan.

### Maintenance and retention

- `OPTIMIZE` compacts small files and can reduce file-open/metadata overhead.
- Z-Ordering colocates values to help data skipping for suitable selective filters; it has maintenance cost and is not always the best layout.
- Liquid clustering is an adaptive layout option for supported workloads/tables.
- Partitioning helps when tables are large and queries filter on suitable low/moderate-cardinality columns. Too many/high-cardinality partitions create overhead.
- Data skipping uses file statistics to avoid reading files whose value ranges cannot match a predicate.

Choose layout from real query patterns. Maintenance is not automatically useful for small or rarely queried tables. Predictive optimization may automate maintenance for eligible managed tables; monitor results.

`VACUUM` physically removes eligible unreferenced files after a retention threshold. It reclaims storage but can make older snapshots unrestorable. Retention is a recovery/compliance decision. Coordinate it with streaming lag, long-running readers, time travel, and backup policy; do not disable safety checks casually. Log retention alone cannot restore deleted data files.

Converting Parquet to Delta means establishing a valid Delta log over the data using a supported conversion process, then registering the location. A plain table declaration over arbitrary Parquet files does not create Delta transaction history. Ensure other writers do not mutate the source out of band.

### Change Data Feed

CDF records row-level changes committed to a Delta table when enabled. It provides change type and commit metadata, allowing downstream consumers to apply inserts, update post-images, and deletes. It does not capture out-of-protocol file edits. Enable it before the changes needed, retain enough history for consumer lag/recovery, track last processed version, and make downstream writes replay-safe.

## 3. Ingestion and medallion design

Medallion layers describe increasing refinement, not mandatory products:

1. **Bronze (raw):** preserve source fidelity and ingestion metadata so data can be replayed. Track source path, ingestion time, batch/offset, and source key as useful.
2. **Silver (validated/conformed):** parse types, standardize, deduplicate, apply CDC, enforce quality, and quarantine invalid records.
3. **Gold (business-ready):** publish facts, dimensions, aggregates, and stable metrics for BI/apps.

Example: land raw order JSON in Bronze; parse, deduplicate and validate amounts in Silver; calculate daily revenue by product/region in Gold. Layers improve replay and reuse, but each copy costs storage and maintenance.

### Ingestion choices

- **Batch:** bounded snapshots/files on a schedule; simple when latency needs are modest.
- **Auto Loader:** incrementally discovers cloud files with scalable file discovery and a durable checkpoint. Schema tracking is separate from the checkpoint.
- **Structured Streaming:** continuously or periodically processes supported sources, saving progress/state in its checkpoint.
- **Managed connectors (Lakeflow Connect):** manage ingestion for supported sources. Verify initial load, cursor/CDC behavior, deletes, schema changes, limits, and cost. A connector does not define Silver/Gold business rules.

Preserve replayable raw input where practical. Make ingestion idempotent, track source identity/offsets, and reconcile counts or freshness. Do not assume file arrival time is business event time.

### Multiplex Bronze and data quality

One multiplex Bronze pattern lands related record types in a common table with record type, raw payload, source, and ingestion metadata. Downstream streams filter by type into dedicated Silver tables. It simplifies landing and centralizes metadata, but can create a shared bottleneck; split streams when SLA, schema, or retention needs differ.

Quality checks cover completeness, validity, uniqueness, referential integrity, freshness/volume, and source-to-target reconciliation. For invalid data, choose explicitly: measure and keep, drop with metrics, fail, or quarantine. Quarantine should retain raw payload, reason/rule version, source identity, and ingestion time. Silent dropping loses evidence.

Lakeflow expectations can record violations, drop rows, or fail an update. Fail fast when an invalid record makes output unsafe (such as missing an upsert key); quarantine recoverable records when pipeline progress matters. Monitor violation rates and freshness, not only job status.

A **view** stores query logic and reads sources at query time. A **materialized view** stores query output and refreshes as inputs change. A **streaming table** incrementally maintains state for arriving data. Choose by freshness, latency, supported source, and refresh/cost contract.

## 4. Streaming, CDC, and dimensions

### Checkpoints, recovery, late data

A production stream needs source, target, durable checkpoint, identity/permissions, monitoring, and recovery plan. Checkpoints store source progress and state for stateful operations. Give each query its own path; do not share checkpoints. Auto Loader schema tracking has its own location.

Restart with the same compatible source, logic, and checkpoint to resume. Deleting a checkpoint can replay input or discard state. For incompatible changes to keys, stateful logic, or source/output semantics, create a deliberate migration: replay into a separate target, validate, then switch consumers.

Event time is when the business event occurred; processing time is when Databricks received it. A **watermark** bounds how long state is kept for late events. Longer watermarks capture more late data but use more state. Define what happens beyond the allowed lateness: drop with metrics, route to late data, or recompute affected windows. Stream-stream joins need event-time bounds (e.g., payment within two hours of order) to avoid retaining unmatched state forever.

If continuous latency is unnecessary, an available-now trigger can process available data and stop; a scheduled run resumes later. Monitor arrival vs processing rate, oldest unprocessed age, batch duration, failed batches, state size, and business freshness.

### Joins and deduplication

A **stream-static join** enriches events from a dimension snapshot; it does not automatically re-enrich old outputs when the dimension changes. A **stream-stream join** matches two changing inputs and requires time bounds/watermarks to control state.

Deduplicate by stable business/event key. With a watermark, state is bounded, but a duplicate arriving after the horizon may not be recognized. Document that behavior. A hash can help compare payloads but should not replace a reliable business key.

### CDC and SCD

CDC carries inserts, updates, and deletes. Reliable processing needs stable business keys, operation type, deterministic ordering sequence (LSN/version or timestamp plus tie-breaker), initial snapshot boundary, delete/partial-update semantics, progress/replay, and reconciliation. An older event must not overwrite a newer one. Clarify whether null means “set null” or “field not included.”

- **SCD Type 1:** overwrite old value; keep current truth only.
- **SCD Type 2:** expire old row and insert new version; keep history with business key, version/surrogate key, `effective_from`, `effective_to`, `is_current`. Use half-open intervals (`from <= t < to`) to avoid boundary overlap.
- **SCD Type 3:** retain limited prior value in an extra column; useful only for shallow fixed history.

For Type 2, a customer moving East→West retains an East row valid until change time and a West row from that instant. Facts join to the dimension version valid at event time. Enforce one current version per key and deterministic ordering. AUTO CDC in Lakeflow can manage common Type 1/2 patterns, but sequencing, deletes, and semantics remain design choices. Snapshot CDC cannot infer changes between snapshots it never observed.

For Delta CDF, process inserts/update post-images as upserts and deletes as deletes/tombstones. Track the last source version, retain enough history, make replay safe, and reconcile downstream keys/counts periodically.

## 5. Lakeflow pipelines and jobs

Apache Spark Declarative Pipelines (SDP; older notes often say DLT) lets you define datasets/dependencies declaratively; the engine plans execution. Databricks Lakeflow Pipelines add managed updates, expectations, AUTO CDC options, and event logs. Use pipelines for related datasets and refreshes; use general Jobs for broader orchestration such as API calls or unrelated systems.

Define source, streaming tables/materialized views, expectations, target catalog/schema, and refresh behavior. Develop safely, validate output/event metrics, then deploy with production identity. Before full refresh, estimate reread volume and upstream retention and understand downstream effects.

A Lakeflow Job is a DAG of tasks; dependencies gate execution, independent tasks can run in parallel. Tasks include notebooks, Python, SQL, pipelines, and supported task types. Separate stages so failures and reruns are clear. Decide run-as identity, compute/runtime, parameters, retries, timeout, concurrency, notifications, permissions, and schedule.

Repair runs rerun selected failed tasks; verify successful upstream outputs first. Backfills should share parameterized code with normal runs, be idempotent, bounded in concurrency, and checked with counts/key totals.

**Idempotency** means rerunning the same input leaves the same correct result. It protects against a write succeeding before the task reports success. Use bounded partition replacement, keyed `MERGE`, or temporary output plus validated publish. Retries help transient failures, not bad logic/data or deterministic permission errors.

Use run details and pipeline event logs to identify failing task/dataset, source range, quality metrics, and error. Track freshness, durations, volumes, rejected rows, lag, and cost. A green run can still produce stale/incomplete business data.

## 6. Performance and cost

### Diagnose before tuning

1. Confirm output and input volume are expected.
2. Inspect Spark UI/query profile: long tasks, skew, spill, failed tasks, shuffle, executor pressure.
3. Inspect `explain("formatted")`: scans, filters, joins, exchanges, sorts.
4. Inspect file counts/sizes, partition distribution, statistics, and pruning.
5. Change one factor and compare runtime, data scanned, shuffle, cost, and correctness.

Reduce work first: filter early, select needed columns, use built-in SQL functions over Python UDFs where possible, remove redundant `distinct`, global sort, repeated actions/calculations, and use columnar formats. Process incrementally when change detection is reliable.

Shuffles cost network/disk. `repartition()` redistributes and normally shuffles; `coalesce()` often reduces partitions with less movement but can leave uneven work. **Skew** means a few keys/partitions dominate task time. Diagnose task sizes/durations, then consider AQE, broadcast, salting, pre-aggregation, or layout changes. Salting adds complexity/work; use only after measurement. AQE adapts supported plan choices at runtime.

**Broadcast join:** distribute a sufficiently small side to avoid shuffling the large side; check memory. **Sort-merge:** handles large inputs but generally shuffles/sorts both. Filter/project before joins, ensure compatible key types, inspect the plan, and avoid hints without evidence.

Delta performance: compact small files when overhead warrants; use pruning/skipping and clustering for actual predicates; avoid excessive partitions. For large `MERGE`, deduplicate/filter source, constrain target scan only when correct, inspect skew, and track files touched. CDF/incremental processing can avoid repeated full scans.

- **Cache/persist:** reuse computed data across actions; costs memory/storage, so cache only when repeat use justifies it.
- **Checkpoint:** materializes to reliable storage and truncates lineage; adds I/O.
- **Local checkpoint:** faster but executor-local and not durable recovery.

Right-size compute, use autoscaling when it helps, evaluate Photon where compatible, and use ephemeral job compute for scheduled workloads. SQL warehouses need auto-stop/scaling suited to concurrency and SLA. Tag and attribute cost where possible. Cost per successful workload/business unit is more useful than utilization alone.

## 7. Governance and security

Unity Catalog centralizes governance across workspaces. Namespace: `catalog.schema.object`. A metastore is the top-level governance container; catalogs organize domains/environments; schemas organize related assets. Workspace is not itself a data permission boundary; workspace bindings can restrict catalog use. Unity Catalog adds grants, ownership, lineage, audit, and governed storage access beyond the legacy Hive metastore.

Use account users, groups, and service principals. Assign access to groups. Humans develop; service principals deploy/run production. Keep admin roles narrow. Privileges can inherit from parent securables. Data access commonly needs `USE CATALOG`, `USE SCHEMA`, and the object privilege (`SELECT`, `MODIFY`, etc.). Ownership is powerful; transfer objects to durable groups/service principals when people leave. Use least privilege and review grants/inheritance regularly.

- **Storage credential:** governed cloud identity for storage.
- **External location:** governed path paired with a storage credential.
- **Volume:** governed access to non-tabular files.

Both cloud IAM and catalog privileges must allow access. Prefer governed objects rather than bypassing governance with direct paths.

**Row filters** restrict visible records; **column masks** transform/hide values. Dynamic views can implement policies but become hard to maintain at scale. Group-aware policy or user-to-tenant mapping tables can scale data-driven access. Attribute/tag-based access control (ABAC) applies rules from supported principal/object attributes. Test representative human, service, and admin identities.

Lineage helps impact analysis; audit logs support investigations. Neither replaces data validation or access reviews. Review who can read/modify, why, whether ownership is durable, and whether sensitive fields need masks.

Store credentials in secret management with narrow ACLs; never hardcode or print secrets. Prefer OAuth machine-to-machine service principal auth for automation over personal tokens. Network protection complements identity and catalog policy.

Delta Sharing lets providers grant governed data access to recipients without traditional copying into their account. Sharing can use open protocol recipients or Databricks-to-Databricks identity sharing. Define scope, recipient auth, revocation, audit, and cost; sharing does not replace data classification.

## 8. SQL, BI, and serving

Databricks SQL includes SQL warehouses, query editor/saved queries, dashboards, alerts, history, data explorer, views, functions, and materialized views. A warehouse is managed compute for SQL and BI. Configure type, size, auto-stop, scaling, permissions, and tags around concurrency, latency, and workload. Serverless/classic/pro availability varies by cloud/account.

Parameterized queries vary values such as date/region safely; do not concatenate untrusted SQL. Dashboards combine saved queries, visualizations, filters, layout, sharing, and schedules. Alerts evaluate query results against a condition on a schedule; test thresholds, null/empty output, schedule, and notification channel. Make alerts actionable.

Power BI/Tableau connect through a warehouse with connector/driver, host, HTTP path, and supported auth. Users need workspace/warehouse access plus Unity Catalog privileges.

- **Import/extract:** copies data to BI; can be fast but may be stale and duplicates storage.
- **DirectQuery/live:** queries Databricks interactively; fresher, but latency/concurrency/warehouse cost depend on query and model.

Optimize serving tables, limit repetitive dashboard queries, size warehouse for concurrency, and measure end-to-end latency. Partner Connect can simplify initial setup; manual connection provides control. Native AI/BI dashboards are another option.

The Databricks SQL CLI executes queries against a warehouse. Use current CLI/auth methods; older SQL CLI and PAT examples may be stale. Avoid credentials in shell history. Transfer ownership of jobs, queries, alerts, and tables to a team/service identity and recheck dependencies/permissions.

## 9. Testing, deployment, and tooling

Keep reusable logic in importable Python modules; keep notebooks thin. Common project structure: `src/`, `notebooks/`, `tests/`, `databricks.yml`, dependencies, CI workflow. Use feature branches and reviewed PRs; represent dev/staging/prod as deployment targets rather than long-lived environment-specific code branches. Do not hand-edit production.

Test at several levels:

- **Unit:** functions/transforms with small representative data (`pytest`, local Spark or suitable runtime).
- **Integration:** multiple steps/tables in a development workspace/job.
- **End-to-end:** source-to-output workflow in staging-like conditions.
- **Data quality/reconciliation:** schema, constraints, uniqueness, counts, business totals.

Include duplicates, nulls, late records, deletes, schema additions, empty input, and reruns. Notebook invocation can be an integration check, not a substitute for unit tests.

**Declarative Automation Bundles (Asset Bundles)** define jobs/pipelines and related resources as code. Targets hold environment-specific host/settings/permissions/run identity. Validate, test, deploy to dev, integration-check, approve/release, deploy prod, monitor. A repeatable deployment updates defined resources. Use service principal OAuth M2M in CI, protected secrets, narrow permissions, and rollback/redeploy plans.

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run etl_job -t dev
```

CLI and REST API manage jobs/runs, compute, workspace files, and SQL resources. Use service identities, least privilege, retries/backoff for transient errors, and idempotent definitions. CLI schemas/flags evolve; follow the installed version. Prefer bundles over scattered imperative resource creation for repeatable app deployments.

`dbutils` provides notebook utilities (widgets, secrets, supported filesystem operations, notebook invocation). Widgets parameterize notebooks. `%sql`, `%python`, `%scala`, `%fs`, and `%run` are notebook conveniences. DBFS is a compatibility abstraction; prefer governed Unity Catalog tables/volumes and external locations for production data. Avoid assuming legacy DBFS root/mount patterns are recommended.

CI should run tests and bundle validation on PRs, deploy after merge, then run integration checks and monitor. Keep environment config out of business logic. Code rollback does not reverse data mutations; make migrations backward-compatible or explicitly reversible.

## 10. Reliability and disaster recovery

Define freshness/availability goals, **RPO** (acceptable data loss window), and **RTO** (acceptable restoration time). High availability limits interruption within a system/region; disaster recovery restores service after larger failure, deletion, or compromise. Plan both compute/workspace and data recovery.

Monitor freshness/oldest input, input/output/rejected counts, stream rates/batch/state/checkpoint health, job duration/retries, query latency/queueing, storage growth, small files, compute spend, and audit events. Alert on business SLOs (“orders no more than 15 minutes behind”), not only process health. Find cause before retrying; repeated retries can worsen backlog or duplicate side effects.

Recovery planning includes source replay/checkpoints, Delta data/log retention, catalog/metastore/grants, workspace assets, secrets/network config, job definitions, and service identities. A secondary workspace is not a DR plan without data, identity, secrets, and deployment definitions. Keep assets in Git/bundles; use suitable backup/replication; document restore order, cutover, and failback. Choose warm standby, pilot light, or rebuild-on-demand based on RTO/RPO and cost. Test restore of correctness and access—not just workspace availability.

## 11. Production scenarios

### Late daily files

Use Auto Loader with durable checkpoint, source path and business date metadata, and idempotent processing by file identity/key. Track expected arrivals and freshness. Merge or reprocess bounded affected dates; quarantine malformed records and reconcile counts. Avoid full-lake overwrite for one late partition.

### Source database customer sync

Use a supported connector or CDC feed. Define initial snapshot/offset boundary, then apply ordered changes by stable key. Deduplicate by sequence, handle deletes, select Type 1 vs Type 2 based on history needs, checkpoint progress, make merges replay-safe, reconcile keys, and alert on lag.

### Separate development and production

Use distinct governed catalogs/schemas, workspace bindings where needed, group grants, and separate deployment/run service principals. Restrict developer production access. Promote reviewed bundles through targets, audit grants, and test real identities.

### Expensive dashboard

Inspect query profile/history for scans, joins, repeated work, and concurrency. Optimize serving model/table, filter early, use suitable clustering/statistics, and consider materialized results for repeated aggregates. Tune warehouse scaling/auto-stop to SLA; compare freshness, latency, and cost.

### Stream stopped for hours

Check source retention, checkpoint, offsets/state, and error. If compatible, restart with same checkpoint and monitor backlog drain/capacity. If checkpoint/logic is incompatible, replay into a safe target, validate, and switch consumers. Do not delete checkpoint as the first troubleshooting step.

### Schema change broke consumers

Use lineage to identify impact. Preserve raw input, revise parsing/schema deliberately, maintain compatibility, migrate target under control, test old/new records, and backfill if needed. Quarantine unexpected shapes and roll out dependent consumers in order.

### Slow production MERGE

Inspect plan and file metrics; deduplicate/filter source, check key skew, reduce target scan only if correct, and assess layout. Compact or cluster only when measurements justify. Compare files touched, duration, cost, and row-level correctness.

## 12. Interview framework

For a design question, answer in this order:

1. **Requirements:** volume, latency, correctness, retention, consumers, security, RPO/RTO.
2. **Ingestion:** source capability, initial load, incremental cursor, deletes, schema changes, replay.
3. **Data model:** layers, keys, event time, quality, history semantics.
4. **Processing:** batch/stream choice, state/checkpoint, idempotency, late data, concurrency.
5. **Serving:** layout, SQL/BI/API, freshness, workload isolation.
6. **Governance:** ownership, least privilege, secrets, network, audit.
7. **Operations:** orchestration, retries, monitoring, backfill, recovery, DR.
8. **Trade-offs and validation:** why it meets SLA, what it costs, correctness checks, measurable success.