# Apache Iceberg Features Comparison Suite

A comprehensive three-way comparison of table formats demonstrating the evolution from traditional Hive tables to Apache Iceberg, highlighting feature differences and platform-specific limitations in Databricks.

## 📁 Project Structure

This directory contains three comparison notebooks:

1. **[Traditional Hive Table Demo](./Traditional%20Hive%20Table%20Demo)** - Baseline comparison showing traditional Hive limitations
2. **[Apache Iceberg Features Demo](./Apache%20Iceberg%20Features%20Demo)** - Databricks managed Iceberg with platform constraints
3. **[Apache Iceberg Native Features Demo](./Apache%20Iceberg%20Native%20Features%20Demo)** - Full native Iceberg features (requires Classic cluster)

All three notebooks use the same dataset (10,000 employee records) for fair comparison.

---

## 🎯 Feature Comparison Matrix

| Feature | Traditional Hive | Databricks Iceberg | Native Iceberg |
|---------|-----------------|-------------------|----------------|
| **Expression partitioning** | ❌ | ❌ | ✅ |
| **Manual partitioning** | ✅ | ✅ | ✅ |
| **Metadata tables** | ❌ | ❌ | ✅ |
| **Time travel** | ❌ | ✅ (versions) | ✅ (snapshots) |
| **Partition evolution** | ❌ | ❌ | ✅ |
| **Schema evolution** | ⚠️ Limited | ✅ | ✅ |
| **Add columns** | ✅ | ✅ | ✅ |
| **Rename columns** | ❌ | ✅ | ✅ |
| **Row-level UPDATE** | ⚠️ Limited | ✅ | ✅ |
| **Row-level DELETE** | ⚠️ Limited | ✅ | ✅ |
| **File compaction** | ✅ OPTIMIZE | ✅ OPTIMIZE | ✅ Procedures |
| **Hidden partitioning** | ❌ | ⚠️ Clustering | ✅ |

---

## 📚 Feature Deep Dive: FAQ

### 1. Expression-Based Partitioning

**Q: What is expression-based partitioning?**

A: Expression-based partitioning allows you to partition data using transform functions directly in the partition specification, without creating physical columns.

**Example:**
```sql
-- Native Iceberg: Partition by month using transform function
CREATE TABLE events (
    event_id INT,
    event_time TIMESTAMP,
    user_id STRING
)
USING iceberg
PARTITIONED BY (months(event_time));  -- ✅ Transform function!
```

**Q: Why can't Hive do this?**

A: Traditional Hive requires you to create explicit partition columns. To partition by month, you must:
1. Add a separate `month` column to your schema
2. Manually extract and populate the month value
3. Partition on that physical column

```sql
-- Hive: Must create physical partition column
CREATE TABLE events (
    event_id INT,
    event_time TIMESTAMP,
    user_id STRING,
    event_month STRING  -- ❌ Must add physical column
)
PARTITIONED BY (event_month);  -- Can only use explicit column
```

**Q: What about Databricks Managed Iceberg?**

A: Databricks managed Iceberg tables in Unity Catalog also cannot use expression-based partitioning on Serverless compute. You must use column-based partitioning like Hive.

**Benefits of Native Iceberg:**
- No schema pollution with derived columns
- Automatic partition pruning based on filter predicates
- Available transforms: `years()`, `months()`, `days()`, `hours()`, `bucket()`, `truncate()`

---

### 2. Metadata Tables

**Q: What are metadata tables?**

A: Metadata tables are system-generated tables that provide introspection into table internals without querying the actual data.

**Available in Native Iceberg:**
- `.partitions` - View partition statistics
- `.files` - View data file details (size, record count, paths)
- `.snapshots` - View all table snapshots with operations
- `.history` - View snapshot lineage
- `.manifests` - View manifest file information

**Example:**
```sql
-- Native Iceberg: Query partition metadata
SELECT 
  partition,
  record_count,
  file_count
FROM catalog.schema.table.partitions;
```

**Q: How does Hive handle this?**

A: Hive provides limited metadata access through commands:
- `SHOW PARTITIONS table_name` - Lists partition values only
- `DESCRIBE EXTENDED table_name` - Basic table info
- No access to file-level statistics or snapshot history

**Q: What about Databricks Managed Iceberg?**

A: Databricks provides alternative commands but not the native Iceberg metadata tables:
- `DESCRIBE DETAIL table_name` - Table details and file counts
- `DESCRIBE HISTORY table_name` - Version history (similar to time travel log)

**Benefits of Native Iceberg:**
- Rich, queryable metadata
- Join metadata with actual data for analysis
- Track data quality metrics over time
- Understand storage layout and file sizes

---

### 3. Time Travel

**Q: What is time travel?**

A: Time travel allows you to query historical versions of your table, enabling auditing, debugging, and recovery from mistakes.

**Example (Native Iceberg):**
```sql
-- Query table as it was at a specific snapshot
SELECT * FROM table 
VERSION AS OF '12345678901234567890';  -- Snapshot ID

-- Or by timestamp
SELECT * FROM table 
TIMESTAMP AS OF '2026-06-01 10:00:00';
```

**Example (Databricks Iceberg):**
```sql
-- Query by version number
SELECT * FROM table VERSION AS OF 0;  -- First version
SELECT * FROM table VERSION AS OF 5;  -- Fifth version
```

**Q: Why doesn't Hive support time travel?**

A: Traditional Hive tables don't maintain version history. Each write operation directly modifies or overwrites files. To achieve similar functionality, you would need:
- Manual snapshot/backup strategies
- External versioning systems
- Delta Lake (Databricks proprietary format)

**Q: What's the difference between Databricks and Native Iceberg time travel?**

| Aspect | Databricks Iceberg | Native Iceberg |
|--------|-------------------|----------------|
| **Identifier** | Version number (0, 1, 2...) | Snapshot ID (UUID) |
| **Syntax** | `VERSION AS OF <number>` | `VERSION AS OF '<snapshot_id>'` |
| **Timestamp** | Limited support | Full timestamp support |

**Use Cases:**
- Rollback after incorrect updates
- Audit data changes
- Compare data across time periods
- Recover accidentally deleted data

---

### 4. Partition Evolution

**Q: What is partition evolution?**

A: Partition evolution allows you to change your partitioning strategy over time without rewriting existing data. Old data keeps its original partitions; new data uses the new partition scheme.

**Example (Native Iceberg):**
```sql
-- Start with monthly partitions
CREATE TABLE events (
    event_id INT,
    event_time TIMESTAMP
)
USING iceberg
PARTITIONED BY (months(event_time));

-- Later: Switch to daily partitions without rewriting data
ALTER TABLE events 
DROP PARTITION FIELD months(event_time);

ALTER TABLE events 
ADD PARTITION FIELD days(event_time);

-- Old files: monthly partitions (unchanged)
-- New files: daily partitions
```

**Q: Why is this impossible in Hive?**

A: Hive's partition columns are part of the table schema. Changing partitioning requires:
1. Create new table with new partition scheme
2. Copy ALL data from old table to new table (expensive!)
3. Drop old table
4. Rename new table

For a 100TB table, this means rewriting 100TB of data.

**Q: What about Databricks Managed Iceberg?**

A: Databricks managed Iceberg tables on Serverless do not support partition evolution. You would need to rewrite the table like Hive.

**Use Cases:**
- Start with coarse partitioning (yearly), refine to monthly as data grows
- Adjust partitioning based on query patterns
- Optimize without downtime or full rewrites

---

### 5. Schema Evolution

**Q: What schema operations are supported?**

**Native Iceberg & Databricks Iceberg:**
- ✅ Add new columns
- ✅ Rename columns
- ✅ Drop columns
- ✅ Reorder columns
- ✅ Change column types (with promotion rules)
- ✅ Update column comments

**Traditional Hive:**
- ✅ Add new columns (at the end only)
- ❌ Rename columns (not supported)
- ⚠️ Drop columns (limited support)
- ❌ Reorder columns (not supported)
- ⚠️ Type changes (very limited)

**Example (Iceberg):**
```sql
-- Add column
ALTER TABLE employees ADD COLUMN department_code STRING;

-- Rename column (works in Iceberg, fails in Hive)
ALTER TABLE employees RENAME COLUMN dept_name TO department;

-- Change type (with promotion rules)
ALTER TABLE employees ALTER COLUMN salary TYPE BIGINT;
```

**Q: Why is Hive limited?**

A: Hive's metadata is tightly coupled with file schema. Schema changes often require:
- Rewriting data files
- Manual metadata updates
- Risk of data corruption

Iceberg uses schema evolution with a schema ID system, allowing backward and forward compatibility without rewriting files.

---

### 6. Row-Level Operations (UPDATE/DELETE)

**Q: What are row-level operations?**

A: The ability to update or delete specific rows in a table efficiently without rewriting entire partitions.

**Example (Iceberg):**
```sql
-- Update specific rows
UPDATE employees 
SET salary = 175000 
WHERE emp_id = 12345;

-- Delete specific rows
DELETE FROM employees 
WHERE join_date < '2020-01-01';

-- Merge (upsert)
MERGE INTO employees AS target
USING updates AS source
ON target.emp_id = source.emp_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**Q: How does Hive handle this?**

A: Traditional Hive has very limited support:
- UPDATE/DELETE require full table scans
- Often requires rewriting entire partitions
- Performance degrades significantly with large tables
- Many Hive deployments disable UPDATE/DELETE entirely

**Q: How does Iceberg make this efficient?**

A: Iceberg uses **delete files** (position deletes and equality deletes):
- Mark rows as deleted without rewriting data files
- Background compaction merges deletes later
- Readers automatically skip deleted rows

**Performance Impact:**
- Hive UPDATE on 1 row in 1TB partition: Rewrite 1TB
- Iceberg UPDATE on 1 row in 1TB partition: Write small delete file (~KB)

---

### 7. File Compaction

**Q: Why is compaction needed?**

A: Streaming writes and frequent updates create many small files, causing:
- Slow query performance (too many files to open)
- Metadata overhead
- Inefficient storage

**Hive & Databricks Iceberg:**
```sql
-- Manual compaction command
OPTIMIZE table_name;
```
- Must run manually or schedule separately
- All-or-nothing operation
- Limited control over compaction strategy

**Native Iceberg:**
```sql
-- Fine-grained control with system procedures
CALL catalog.system.rewrite_data_files(
  table => 'schema.table',
  strategy => 'sort',
  sort_order => 'event_time DESC',
  options => map('target-file-size-bytes', '134217728')
);

-- Expire old snapshots
CALL catalog.system.expire_snapshots(
  table => 'schema.table',
  older_than => TIMESTAMP '2026-06-01',
  retain_last => 10
);

-- Remove orphan files
CALL catalog.system.remove_orphan_files(
  table => 'schema.table'
);
```

**Benefits of Native Iceberg:**
- Granular control over compaction strategy
- Sort data during compaction
- Target specific file sizes
- Incremental compaction (not all-or-nothing)
- Rich ecosystem of maintenance procedures

---

### 8. Hidden Partitioning

**Q: What is hidden partitioning?**

A: Hidden partitioning means users don't need to specify partition filters in queries - the query engine automatically prunes partitions based on regular filter predicates.

**Example (Native Iceberg):**
```sql
-- Table partitioned by months(event_time)

-- User query (no partition filter!)
SELECT * FROM events 
WHERE event_time >= '2026-06-01' 
  AND event_time < '2026-07-01';

-- Iceberg automatically:
-- 1. Recognizes this query needs June 2026 data
-- 2. Prunes all other month partitions
-- 3. Only reads June partition files
```

**Hive Equivalent:**
```sql
-- Table partitioned by month column

-- User MUST specify partition filter
SELECT * FROM events 
WHERE event_time >= '2026-06-01' 
  AND event_time < '2026-07-01'
  AND month = '2026-06';  -- ❌ Must remember to add this!

-- Forgetting the partition filter = full table scan!
```

**Q: What about Databricks Managed Iceberg?**

A: Databricks offers **Liquid Clustering** as an alternative:
- Automatic data organization
- No explicit partition columns
- Adaptive optimization based on query patterns
- Not the same as Iceberg's hidden partitioning, but similar benefits

**Benefits:**
- Simpler queries (no partition column awareness needed)
- Fewer user errors (forgetting partition filters)
- Easier maintenance (no manual partition management)

---

## 🚀 Getting Started

### Run on Databricks Serverless (Now)
1. Open **Traditional Hive Table Demo**
2. Open **Apache Iceberg Features Demo**
3. Run all cells to see feature comparison

### Run Native Iceberg Demo (Requires Classic Cluster)
1. Create a Databricks Classic Cluster (not Serverless)
2. Install Iceberg JAR via cluster libraries:
   - Maven: `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2`
3. Open **Apache Iceberg Native Features Demo**
4. Run all cells to see full Iceberg capabilities

---

## 🎓 Key Takeaways

**Why Iceberg is Better than Hive:**
1. 🎯 **Partition Evolution** - Change partition strategy without rewrites
2. 🕐 **Native Time Travel** - Query historical data easily
3. 🔄 **Full Schema Evolution** - Add, rename, reorder columns safely
4. 📊 **Metadata Tables** - Rich introspection capabilities
5. ⚡ **Hidden Partitioning** - Automatic partition pruning
6. 🔧 **Row-Level Operations** - Efficient UPDATE/DELETE/MERGE

**Why Use Databricks Managed Iceberg:**
- Unity Catalog integration
- Automatic optimizations
- Liquid clustering alternative
- Enterprise governance
- Serverless compute support

**When to Use Native Iceberg:**
- Need full Iceberg features (expression partitioning, metadata tables)
- External engine compatibility (Trino, Presto, Flink)
- Multi-engine environments
- Advanced partition strategies
- Maximum flexibility

---

## 📖 Resources

- [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/)
- [Databricks Iceberg Documentation](https://docs.databricks.com/en/iceberg/index.html)
- [Iceberg Spark DDL](https://iceberg.apache.org/docs/latest/spark-ddl/)
- [Iceberg Spark Procedures](https://iceberg.apache.org/docs/latest/spark-procedures/)

---

## 📝 Notes

- All three notebooks use the same test dataset (10,000 employee records) for fair comparison
- Databricks Unity Catalog managed tables MUST use Delta format (cannot create true Parquet/Hive tables)
- The "Traditional Hive Table Demo" uses Delta format with Hive-style partitioning due to this Databricks limitation
- Native Iceberg features require a Classic cluster with Iceberg runtime JAR installed

---

**Created:** June 2026  
**Last Updated for Sathiya:** June 25, 2026