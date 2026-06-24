# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Title and Introduction
# MAGIC %sql
# MAGIC %md
# MAGIC # Traditional Hive Table Demo (Baseline Comparison)
# MAGIC
# MAGIC This notebook demonstrates **traditional Hive table** features to compare against Apache Iceberg capabilities.
# MAGIC
# MAGIC ## What This Notebook Shows:
# MAGIC 1. ❌ **No Hidden Partitioning** - Must manually specify partition columns
# MAGIC 2. ⚠️ **Limited Schema Evolution** - Cannot rename columns easily
# MAGIC 3. ❌ **No Native Time Travel** - Requires Delta Lake for versioning
# MAGIC 4. ❌ **No Partition Evolution** - Changing partitions requires full table rewrite
# MAGIC 5. ⚠️ **File Compaction** - Manual OPTIMIZE needed
# MAGIC
# MAGIC ## Purpose:
# MAGIC This serves as a **baseline comparison** to highlight what Iceberg brings to the table.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Three-Way Comparison Available:
# MAGIC 1. **This Notebook** - Traditional Hive (baseline)
# MAGIC 2. **Databricks Managed Iceberg** - Iceberg with Databricks limitations
# MAGIC 3. **Native Iceberg** - Full Iceberg features (requires Classic cluster)

# COMMAND ----------

# DBTITLE 1,Step 1: Create Hive Table
# MAGIC %sql
# MAGIC %md
# MAGIC ### Step 1: Create Traditional Hive Table with Manual Partitioning
# MAGIC
# MAGIC **Key Difference:** Hive requires you to explicitly manage partition columns.

# COMMAND ----------

# DBTITLE 1,Create Database and Hive Table
# MAGIC %sql
# MAGIC
# MAGIC CREATE DATABASE IF NOT EXISTS iceberg_demo.hive_demo_db;
# MAGIC USE iceberg_demo.hive_demo_db;
# MAGIC
# MAGIC -- Drop table if exists, then create fresh
# MAGIC DROP TABLE IF EXISTS employee_demographics_hive;
# MAGIC
# MAGIC -- ⚠️ DATABRICKS LIMITATION: Unity Catalog managed tables MUST use Delta format
# MAGIC -- Cannot create true Parquet/Hive tables in Unity Catalog
# MAGIC -- We'll use Delta with Hive-style manual partitioning to simulate Hive behavior
# MAGIC
# MAGIC CREATE TABLE employee_demographics_hive (
# MAGIC     emp_id INT,
# MAGIC     name STRING,
# MAGIC     dept_name STRING,
# MAGIC     salary INT,
# MAGIC     performance_score STRING,
# MAGIC     join_date DATE
# MAGIC )
# MAGIC USING DELTA  -- Must use Delta in Unity Catalog (Databricks limitation)
# MAGIC PARTITIONED BY (join_date)  -- Must be explicit column, not transform (Hive-style)
# MAGIC TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported');
# MAGIC

# COMMAND ----------

# DBTITLE 1,Step 2: Load Data
# MAGIC %md
# MAGIC ### Step 2: Load Data Using PySpark (Same Logic as Iceberg Demo)
# MAGIC
# MAGIC **Key Difference:** We reuse the exact same data generation logic to ensure fair comparison.

# COMMAND ----------

# DBTITLE 1,Generate and Load Data
import random
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType

# Schema matching our Hive table definition
schema = StructType([
    StructField("emp_id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("dept_name", StringType(), True),
    StructField("salary", IntegerType(), True),
    StructField("performance_score", StringType(), True),
    StructField("join_date", DateType(), True)
])

first_names = ["John", "Jane", "Michael", "Emily", "David", "Sarah", "James", "Jessica", "Robert", "Karen"]
last_names = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Miller", "Davis", "Garcia", "Rodriguez", "Wilson"]
departments = ["Engineering", "Marketing", "Operations", "Finance", "HR", "Sales"]
scores = ["Excellent", "Good", "Average", "Needs Improvement"]

base_id = 100
start_date = datetime.strptime("2026-01-01", "%Y-%m-%d")

# Generate 10,000 records in 5 batches (same as Iceberg demo)
for batch_num in range(1, 6):
    batch_data = []
    for i in range(2000):
        emp_id = base_id + (batch_num * 2000) + i
        name = f"{random.choice(first_names)} {random.choice(last_names)}"
        dept = random.choice(departments)
        salary = random.randint(60000, 160000)
        random_days = random.randint(0, 150)
        join_date = (start_date + timedelta(days=random_days)).date()
        score = random.choice(scores)
        batch_data.append((emp_id, name, dept, salary, score, join_date))
    
    batch_df = spark.createDataFrame(batch_data, schema=schema)
    batch_df.write.mode("append").insertInto("iceberg_demo.hive_demo_db.employee_demographics_hive")
    
print("Successfully loaded 10,000 records into Hive table!")

# COMMAND ----------

# DBTITLE 1,Step 3: Verify Partitioning
# MAGIC %md
# MAGIC ### Step 3: Verify Partitioning (Manual Process)
# MAGIC
# MAGIC **❌ Limitation:** Hive doesn't have automatic metadata tables like Iceberg.
# MAGIC You must query system tables or use SHOW PARTITIONS.

# COMMAND ----------

# DBTITLE 1,Check Partitions
# MAGIC %sql
# MAGIC -- Show partitions (not as rich as Iceberg's .partitions metadata table)
# MAGIC SHOW PARTITIONS employee_demographics_hive;
# MAGIC
# MAGIC -- Check table details
# MAGIC DESCRIBE DETAIL employee_demographics_hive;

# COMMAND ----------

# DBTITLE 1,Count by Partition
# MAGIC %sql
# MAGIC -- Manually count records per partition
# MAGIC SELECT 
# MAGIC   join_date as partition_date,
# MAGIC   COUNT(*) as record_count
# MAGIC FROM employee_demographics_hive
# MAGIC GROUP BY join_date
# MAGIC ORDER BY join_date;

# COMMAND ----------

# DBTITLE 1,Step 4: Schema Evolution
# MAGIC %md
# MAGIC ### Step 4: Schema Evolution - Limited Capabilities
# MAGIC
# MAGIC **⚠️ Limitation:** Hive has limited schema evolution:
# MAGIC - ✅ Can ADD columns
# MAGIC - ❌ Cannot RENAME columns easily
# MAGIC - ❌ Column order matters for partitioned tables

# COMMAND ----------

# DBTITLE 1,Schema Changes
# MAGIC %sql
# MAGIC -- Add a new column (this works)
# MAGIC ALTER TABLE employee_demographics_hive ADD COLUMNS (is_active BOOLEAN);
# MAGIC
# MAGIC -- Try to rename column (THIS WILL FAIL in traditional Hive)
# MAGIC -- ALTER TABLE employee_demographics_hive RENAME COLUMN dept_name TO department;
# MAGIC -- Error: RENAME COLUMN is not supported for Hive tables
# MAGIC
# MAGIC -- Workaround: Must create new table and copy data
# MAGIC -- (We'll skip this for the demo)
# MAGIC
# MAGIC -- Insert with new column
# MAGIC INSERT INTO employee_demographics_hive VALUES 
# MAGIC (99999, 'Tony Stark', 'Engineering', 250000, 'Excellent', CAST('2026-06-01' AS DATE), true);
# MAGIC
# MAGIC SELECT * FROM employee_demographics_hive WHERE emp_id IN (2001, 99999);

# COMMAND ----------

# DBTITLE 1,Step 5: Time Travel
# MAGIC %md
# MAGIC ### Step 5: Time Travel - Not Available in Hive
# MAGIC
# MAGIC **❌ Major Limitation:** Traditional Hive tables do NOT support time travel.
# MAGIC You would need:
# MAGIC - Delta Lake format (Databricks proprietary)
# MAGIC - Manual backup/snapshot strategy
# MAGIC - External versioning system
# MAGIC
# MAGIC **Iceberg provides time travel natively!**

# COMMAND ----------

# DBTITLE 1,No Time Travel
# MAGIC %sql
# MAGIC -- This syntax does NOT work with traditional Hive tables:
# MAGIC -- SELECT * FROM employee_demographics_hive VERSION AS OF 0;
# MAGIC -- Error: Time travel not supported
# MAGIC
# MAGIC -- To demonstrate: show current data only
# MAGIC SELECT COUNT(*) as current_record_count 
# MAGIC FROM employee_demographics_hive;

# COMMAND ----------

# DBTITLE 1,Step 6: Partition Evolution
# MAGIC %md
# MAGIC ### Step 6: Partition Evolution - Requires Full Table Rewrite
# MAGIC
# MAGIC **❌ Critical Limitation:** Cannot change partition scheme without recreating the table.
# MAGIC
# MAGIC Iceberg allows partition evolution seamlessly. Hive does not.

# COMMAND ----------

# DBTITLE 1,Partition Evolution Limitation
# MAGIC %sql
# MAGIC -- This does NOT work in Hive:
# MAGIC -- ALTER TABLE employee_demographics_hive DROP PARTITION FIELD join_date;
# MAGIC -- Error: Cannot modify partition columns
# MAGIC
# MAGIC -- To change partitioning in Hive, you must:
# MAGIC -- 1. Create a new table with new partition scheme
# MAGIC -- 2. Copy all data
# MAGIC -- 3. Drop old table
# MAGIC -- 4. Rename new table
# MAGIC
# MAGIC -- For this demo, we'll show the limitation without doing the full rewrite
# MAGIC SELECT 'Hive requires full table rewrite to change partitions' as limitation;

# COMMAND ----------

# DBTITLE 1,Step 7: Compaction
# MAGIC %md
# MAGIC ### Step 7: File Compaction
# MAGIC
# MAGIC **⚠️ Works but Manual:** Hive supports compaction via OPTIMIZE (on Databricks).
# MAGIC Not as sophisticated as Iceberg's native procedures.

# COMMAND ----------

# DBTITLE 1,Optimize Table
# MAGIC %sql
# MAGIC -- Compact small files
# MAGIC OPTIMIZE employee_demographics_hive;
# MAGIC
# MAGIC -- Check table details after optimization
# MAGIC DESCRIBE DETAIL employee_demographics_hive;

# COMMAND ----------

# DBTITLE 1,Summary and Comparison
# MAGIC %md
# MAGIC ## Summary: Traditional Hive Limitations
# MAGIC
# MAGIC ### ❌ What Hive CANNOT Do (vs Iceberg):
# MAGIC
# MAGIC 1. **No Expression-Based Partitioning**
# MAGIC    - Hive: Manual partition columns only
# MAGIC    - Iceberg: `months()`, `days()`, `bucket()`, etc.
# MAGIC
# MAGIC 2. **No Metadata Tables**
# MAGIC    - Hive: Must use SHOW PARTITIONS, DESCRIBE
# MAGIC    - Iceberg: `.partitions`, `.files`, `.snapshots`, `.history`
# MAGIC
# MAGIC 3. **No Native Time Travel**
# MAGIC    - Hive: Not available (need Delta Lake)
# MAGIC    - Iceberg: Built-in snapshot-based time travel
# MAGIC
# MAGIC 4. **No Partition Evolution**
# MAGIC    - Hive: Requires full table rewrite
# MAGIC    - Iceberg: ALTER TABLE DROP/ADD PARTITION FIELD
# MAGIC
# MAGIC 5. **Limited Schema Evolution**
# MAGIC    - Hive: Cannot rename columns
# MAGIC    - Iceberg: Full schema evolution support
# MAGIC
# MAGIC 6. **No Hidden Partitioning**
# MAGIC    - Hive: Must explicitly specify partition in queries
# MAGIC    - Iceberg: Automatic partition pruning
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Feature Comparison Matrix
# MAGIC
# MAGIC | Feature | Traditional Hive | Databricks Iceberg | Native Iceberg |
# MAGIC |---------|-----------------|-------------------|----------------|
# MAGIC | Expression partitioning | ❌ | ❌ | ✅ |
# MAGIC | Manual partitioning | ✅ | ✅ | ✅ |
# MAGIC | Metadata tables | ❌ | ❌ | ✅ |
# MAGIC | Time travel | ❌ | ✅ (versions) | ✅ (snapshots) |
# MAGIC | Partition evolution | ❌ | ❌ | ✅ |
# MAGIC | Schema evolution | ⚠️ Limited | ✅ | ✅ |
# MAGIC | Add columns | ✅ | ✅ | ✅ |
# MAGIC | Rename columns | ❌ | ✅ | ✅ |
# MAGIC | Row-level UPDATE | ⚠️ Limited | ✅ | ✅ |
# MAGIC | Row-level DELETE | ⚠️ Limited | ✅ | ✅ |
# MAGIC | File compaction | ✅ OPTIMIZE | ✅ OPTIMIZE | ✅ Procedures |
# MAGIC | Hidden partitioning | ❌ | ⚠️ Clustering | ✅ |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC **Why Iceberg is Better than Hive:**
# MAGIC 1. 🎯 **Partition Evolution** - Change partition strategy without rewrites
# MAGIC 2. 🕐 **Native Time Travel** - Query historical data easily
# MAGIC 3. 🔄 **Full Schema Evolution** - Add, rename, reorder columns safely
# MAGIC 4. 📊 **Metadata Tables** - Rich introspection capabilities
# MAGIC 5. ⚡ **Hidden Partitioning** - Automatic partition pruning
# MAGIC
# MAGIC **Why Use Databricks Managed Iceberg:**
# MAGIC - Unity Catalog integration
# MAGIC - Automatic optimizations
# MAGIC - Liquid clustering
# MAGIC - Enterprise governance
# MAGIC
# MAGIC **When to Use Native Iceberg:**
# MAGIC - Need full Iceberg features
# MAGIC - External engine compatibility
# MAGIC - Multi-engine environments
# MAGIC - Advanced partition strategies
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Related Notebooks
# MAGIC
# MAGIC * **Traditional Hive Demo** (This notebook) - Baseline comparison
# MAGIC * **Databricks Managed Iceberg Demo** - Iceberg with platform constraints
# MAGIC * **Native Iceberg Demo** - Full Iceberg features (requires Classic cluster)
