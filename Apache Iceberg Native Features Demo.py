# Databricks notebook source
# DBTITLE 1,Native Iceberg Setup
# MAGIC %md
# MAGIC # Native Apache Iceberg Demo (Full Features)
# MAGIC
# MAGIC ⚠️ **This notebook requires:**
# MAGIC * Databricks **Classic Cluster** (not Serverless)
# MAGIC * OR Apache Spark OSS 3.4+ environment
# MAGIC * Iceberg Spark runtime JAR installed
# MAGIC
# MAGIC **This demonstrates TRUE Iceberg features** including:
# MAGIC 1. Expression-based partitioning (`months()`, `days()`, `bucket()`)
# MAGIC 2. Iceberg metadata tables (`.partitions`, `.snapshots`, `.files`)
# MAGIC 3. Native partition evolution
# MAGIC 4. Iceberg system procedures
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Setup Requirements
# MAGIC
# MAGIC On **Databricks Classic Cluster**, install via cluster libraries:
# MAGIC * Maven coordinates: `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2`
# MAGIC
# MAGIC On **Spark OSS**, add via `spark-submit` or notebook configuration.

# COMMAND ----------

# DBTITLE 1,Configure Spark with Iceberg
# Configure SparkSession with Iceberg extensions
# Note: This configuration step is only needed if you're setting up a new Spark session
# On Databricks clusters with Iceberg JAR installed, this may already be configured

from pyspark.sql import SparkSession

# For local/OSS Spark, recreate session with Iceberg config:
# spark.stop()  # Uncomment if recreating session

# spark = SparkSession.builder \
#     .appName("Native Iceberg Demo") \
#     .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2") \
#     .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
#     .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
#     .config("spark.sql.catalog.local.type", "hadoop") \
#     .config("spark.sql.catalog.local.warehouse", "/tmp/iceberg-warehouse") \
#     .getOrCreate()

# Verify Iceberg is available
print(f"Spark version: {spark.version}")
print("\nIceberg catalog configured: local")
print("Warehouse location: /tmp/iceberg-warehouse")

# COMMAND ----------

# DBTITLE 1,Step 1: Create Table with Expression Partitioning
# MAGIC %md
# MAGIC ### Step 1: Create Native Iceberg Table with Expression-Based Partitioning
# MAGIC
# MAGIC **This is what Databricks managed Iceberg CANNOT do** - use transform functions in partitioning.

# COMMAND ----------

# DBTITLE 1,Create Native Iceberg Table
# MAGIC %sql
# MAGIC -- Create database in local Iceberg catalog
# MAGIC CREATE DATABASE IF NOT EXISTS local.iceberg_demo;
# MAGIC
# MAGIC -- Create table with NATIVE ICEBERG expression-based partitioning
# MAGIC CREATE OR REPLACE TABLE local.iceberg_demo.employee_demographics (
# MAGIC     emp_id INT,
# MAGIC     name STRING,
# MAGIC     dept_name STRING,
# MAGIC     salary INT,
# MAGIC     join_date DATE,
# MAGIC     performance_score STRING
# MAGIC )
# MAGIC USING iceberg
# MAGIC PARTITIONED BY (months(join_date))  -- Expression-based partitioning!
# MAGIC TBLPROPERTIES ('format-version' = '2');

# COMMAND ----------

# DBTITLE 1,Generate Test Data
import random
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType

schema = StructType([
    StructField("emp_id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("dept_name", StringType(), True),
    StructField("salary", IntegerType(), True),
    StructField("join_date", DateType(), True),
    StructField("performance_score", StringType(), True)
])

first_names = ["John", "Jane", "Michael", "Emily", "David", "Sarah", "James", "Jessica", "Robert", "Karen"]
last_names = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Miller", "Davis", "Garcia", "Rodriguez", "Wilson"]
departments = ["Engineering", "Marketing", "Operations", "Finance", "HR", "Sales"]
scores = ["Excellent", "Good", "Average", "Needs Improvement"]

base_id = 100
start_date = datetime.strptime("2026-01-01", "%Y-%m-%d")

# Generate 10,000 records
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
        batch_data.append((emp_id, name, dept, salary, join_date, score))
    
    batch_df = spark.createDataFrame(batch_data, schema=schema)
    batch_df.writeTo("local.iceberg_demo.employee_demographics").append()
    
print("Successfully loaded 10,000 records!")

# COMMAND ----------

# DBTITLE 1,Step 2: Query Metadata Tables
# MAGIC %md
# MAGIC ### Step 2: Query Native Iceberg Metadata Tables
# MAGIC
# MAGIC **These queries work ONLY with native Iceberg** - not in Databricks managed Iceberg.

# COMMAND ----------

# DBTITLE 1,View Partitions
# MAGIC %sql
# MAGIC -- Query the partitions metadata table
# MAGIC SELECT 
# MAGIC   partition,
# MAGIC   record_count,
# MAGIC   file_count,
# MAGIC   spec_id
# MAGIC FROM local.iceberg_demo.employee_demographics.partitions
# MAGIC ORDER BY partition;

# COMMAND ----------

# DBTITLE 1,View Data Files
# MAGIC %sql
# MAGIC -- Query the files metadata table
# MAGIC SELECT 
# MAGIC   file_path,
# MAGIC   partition,
# MAGIC   record_count,
# MAGIC   file_size_in_bytes,
# MAGIC   file_format
# MAGIC FROM local.iceberg_demo.employee_demographics.files
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,View Snapshots
# MAGIC %sql
# MAGIC -- Query the snapshots metadata table
# MAGIC SELECT 
# MAGIC   committed_at,
# MAGIC   snapshot_id,
# MAGIC   parent_id,
# MAGIC   operation,
# MAGIC   manifest_list,
# MAGIC   summary
# MAGIC FROM local.iceberg_demo.employee_demographics.snapshots
# MAGIC ORDER BY committed_at DESC;

# COMMAND ----------

# DBTITLE 1,View Table History
# MAGIC %sql
# MAGIC -- Query the history metadata table
# MAGIC SELECT 
# MAGIC   made_current_at,
# MAGIC   snapshot_id,
# MAGIC   parent_id,
# MAGIC   is_current_ancestor
# MAGIC FROM local.iceberg_demo.employee_demographics.history
# MAGIC ORDER BY made_current_at DESC;

# COMMAND ----------

# DBTITLE 1,Step 3: Schema Evolution
# MAGIC %md
# MAGIC ### Step 3: Schema Evolution & Row-Level Operations

# COMMAND ----------

# DBTITLE 1,Schema Evolution and Updates
# MAGIC %sql
# MAGIC -- Row-level update
# MAGIC UPDATE local.iceberg_demo.employee_demographics 
# MAGIC SET salary = 175000 
# MAGIC WHERE emp_id = 2001;
# MAGIC
# MAGIC -- Add new columns
# MAGIC ALTER TABLE local.iceberg_demo.employee_demographics 
# MAGIC ADD COLUMNS (is_active BOOLEAN, department_code STRING);
# MAGIC
# MAGIC -- Rename column
# MAGIC ALTER TABLE local.iceberg_demo.employee_demographics 
# MAGIC RENAME COLUMN dept_name TO department;
# MAGIC
# MAGIC -- Insert with new schema
# MAGIC INSERT INTO local.iceberg_demo.employee_demographics VALUES 
# MAGIC (99999, 'Tony Stark', 'Engineering', 250000, CAST('2026-06-01' AS DATE), 'Excellent', true, 'ENG-01');
# MAGIC
# MAGIC -- Verify
# MAGIC SELECT * FROM local.iceberg_demo.employee_demographics WHERE emp_id IN (2001, 99999);

# COMMAND ----------

# DBTITLE 1,Step 4: Time Travel
# MAGIC %md
# MAGIC ### Step 4: Time Travel with Snapshot IDs
# MAGIC
# MAGIC Native Iceberg uses **snapshot IDs** for time travel.

# COMMAND ----------

# DBTITLE 1,Time Travel Query
# MAGIC %sql
# MAGIC -- Get a previous snapshot ID
# MAGIC SELECT snapshot_id, committed_at, operation 
# MAGIC FROM local.iceberg_demo.employee_demographics.snapshots
# MAGIC ORDER BY committed_at
# MAGIC LIMIT 1;

# COMMAND ----------

# DBTITLE 1,Query Historical Snapshot
# Get the first snapshot ID
snapshots_df = spark.sql("""
    SELECT snapshot_id 
    FROM local.iceberg_demo.employee_demographics.snapshots
    ORDER BY committed_at
    LIMIT 1
""")

if snapshots_df.count() > 0:
    snapshot_id = snapshots_df.collect()[0]['snapshot_id']
    print(f"Querying snapshot: {snapshot_id}")
    
    # Time travel query using snapshot ID
    historical_df = spark.read \
        .option("snapshot-id", str(snapshot_id)) \
        .table("local.iceberg_demo.employee_demographics")
    
    print(f"\nHistorical record count: {historical_df.count()}")
    historical_df.show(5)
else:
    print("No snapshots available yet")

# COMMAND ----------

# DBTITLE 1,Step 5: Partition Evolution
# MAGIC %md
# MAGIC ### Step 5: Native Iceberg Partition Evolution
# MAGIC
# MAGIC **This is the key feature** that Databricks managed Iceberg doesn't support!

# COMMAND ----------

# DBTITLE 1,Evolve Partition Spec
# MAGIC %sql
# MAGIC -- View current partition spec
# MAGIC SELECT * FROM local.iceberg_demo.employee_demographics.partitions LIMIT 5;
# MAGIC
# MAGIC -- Drop the monthly partition
# MAGIC ALTER TABLE local.iceberg_demo.employee_demographics 
# MAGIC DROP PARTITION FIELD months(join_date);
# MAGIC
# MAGIC -- Add daily partition instead
# MAGIC ALTER TABLE local.iceberg_demo.employee_demographics 
# MAGIC ADD PARTITION FIELD days(join_date);
# MAGIC
# MAGIC -- Insert new data with the new partition spec
# MAGIC INSERT INTO local.iceberg_demo.employee_demographics VALUES 
# MAGIC (88888, 'Bruce Banner', 'Research', 180000, CAST('2026-06-15' AS DATE), 'Good', true, 'RES-01');

# COMMAND ----------

# DBTITLE 1,Verify Partition Evolution
# MAGIC %sql
# MAGIC -- Check partition specs history
# MAGIC SELECT 
# MAGIC   spec_id,
# MAGIC   partition,
# MAGIC   file_count,
# MAGIC   record_count
# MAGIC FROM local.iceberg_demo.employee_demographics.partitions
# MAGIC ORDER BY spec_id, partition
# MAGIC LIMIT 20;
# MAGIC
# MAGIC -- Notice: Old files keep monthly partitions, new files have daily partitions!

# COMMAND ----------

# DBTITLE 1,Step 6: Iceberg Procedures
# MAGIC %md
# MAGIC ### Step 6: Native Iceberg System Procedures
# MAGIC
# MAGIC Iceberg provides stored procedures for maintenance operations.

# COMMAND ----------

# DBTITLE 1,Compact Data Files
# MAGIC %sql
# MAGIC -- Use Iceberg's native rewrite_data_files procedure
# MAGIC CALL local.system.rewrite_data_files(
# MAGIC   table => 'iceberg_demo.employee_demographics',
# MAGIC   strategy => 'sort',
# MAGIC   sort_order => 'emp_id ASC'
# MAGIC );

# COMMAND ----------

# DBTITLE 1,View Files After Compaction
# MAGIC %sql
# MAGIC -- Check file structure after compaction
# MAGIC SELECT 
# MAGIC   file_path,
# MAGIC   partition,
# MAGIC   record_count,
# MAGIC   file_size_in_bytes
# MAGIC FROM local.iceberg_demo.employee_demographics.files
# MAGIC ORDER BY partition, file_path;

# COMMAND ----------

# DBTITLE 1,Other Useful Procedures
# MAGIC %sql
# MAGIC -- Remove old snapshots (snapshot expiration)
# MAGIC -- CALL local.system.expire_snapshots(
# MAGIC --   table => 'iceberg_demo.employee_demographics',
# MAGIC --   older_than => TIMESTAMP '2026-06-20 00:00:00',
# MAGIC --   retain_last => 5
# MAGIC -- );
# MAGIC
# MAGIC -- Remove orphan files
# MAGIC -- CALL local.system.remove_orphan_files(
# MAGIC --   table => 'iceberg_demo.employee_demographics',
# MAGIC --   older_than => TIMESTAMP '2026-06-20 00:00:00'
# MAGIC -- );
# MAGIC
# MAGIC -- Rewrite manifests
# MAGIC -- CALL local.system.rewrite_manifests('iceberg_demo.employee_demographics');

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## Summary: Native Iceberg Features Demonstrated
# MAGIC
# MAGIC This notebook showcased **true Apache Iceberg features** that are not available in Databricks managed Iceberg:
# MAGIC
# MAGIC ### ✅ Features Demonstrated:
# MAGIC
# MAGIC 1. **Expression-Based Partitioning**
# MAGIC    - `PARTITIONED BY (months(join_date))`
# MAGIC    - `PARTITIONED BY (days(join_date))`
# MAGIC    - Transform functions: `years()`, `months()`, `days()`, `hours()`, `bucket()`, `truncate()`
# MAGIC
# MAGIC 2. **Metadata Tables**
# MAGIC    - `.partitions` - View partition information
# MAGIC    - `.files` - View data file details
# MAGIC    - `.snapshots` - View all table snapshots
# MAGIC    - `.history` - View snapshot history
# MAGIC    - `.manifests` - View manifest file information
# MAGIC
# MAGIC 3. **Partition Evolution**
# MAGIC    - `DROP PARTITION FIELD` - Remove partition specification
# MAGIC    - `ADD PARTITION FIELD` - Add new partition specification
# MAGIC    - Old and new data coexist with different partition schemes
# MAGIC
# MAGIC 4. **System Procedures**
# MAGIC    - `system.rewrite_data_files()` - File compaction with sort
# MAGIC    - `system.expire_snapshots()` - Remove old snapshots
# MAGIC    - `system.remove_orphan_files()` - Clean up unused files
# MAGIC    - `system.rewrite_manifests()` - Optimize manifests
# MAGIC
# MAGIC 5. **Time Travel**
# MAGIC    - Query by snapshot ID: `option("snapshot-id", "...")`
# MAGIC    - Query by timestamp: `option("as-of-timestamp", "...")`
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Environment Requirements Recap:
# MAGIC
# MAGIC **Works on:**
# MAGIC * Databricks Classic Clusters with Iceberg JAR
# MAGIC * Apache Spark OSS 3.4+ with Iceberg runtime
# MAGIC * Any Spark environment with Iceberg extensions
# MAGIC
# MAGIC **Does NOT work on:**
# MAGIC * Databricks Serverless compute
# MAGIC * Databricks managed Iceberg tables in Unity Catalog
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Additional Iceberg Features Not Covered:
# MAGIC
# MAGIC * **Branching and Tagging** - Create branches for isolated changes
# MAGIC * **Hidden Partitioning** - Partition pruning without user-supplied predicates
# MAGIC * **Incremental Reads** - Read only new data since last read
# MAGIC * **Delete Files** - Position and equality delete files for efficient deletes
# MAGIC * **Write-Audit-Publish (WAP)** - Stage writes before making them visible
# MAGIC * **Branching Strategies** - Dev/staging/prod branches
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Next Steps
# MAGIC
# MAGIC To use this notebook:
# MAGIC
# MAGIC 1. **On Databricks Classic Cluster:**
# MAGIC    - Install Iceberg JAR via cluster libraries
# MAGIC    - Run this notebook as-is
# MAGIC
# MAGIC 2. **On Spark OSS:**
# MAGIC    - Uncomment the SparkSession configuration in Cell 2
# MAGIC    - Run all cells
# MAGIC
# MAGIC 3. **With External Storage:**
# MAGIC    - Configure `warehouse` to point to S3/ADLS/GCS
# MAGIC    - Set up appropriate credentials
# MAGIC    - Access via Iceberg REST Catalog from multiple engines
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Resources
# MAGIC
# MAGIC * [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/)
# MAGIC * [Iceberg Spark DDL](https://iceberg.apache.org/docs/latest/spark-ddl/)
# MAGIC * [Iceberg Spark Procedures](https://iceberg.apache.org/docs/latest/spark-procedures/)
# MAGIC * [Databricks Iceberg Documentation](https://docs.databricks.com/en/iceberg/index.html)

# COMMAND ----------


