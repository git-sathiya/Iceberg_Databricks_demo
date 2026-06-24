# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Title and Introduction
# MAGIC %md
# MAGIC # Apache Iceberg E2E Hands-On Demo
# MAGIC This notebook demonstrates Apache Iceberg features including:
# MAGIC 1. **Hidden Partitioning**
# MAGIC 2. **Safe Schema Evolution**
# MAGIC 3. **Time Travel / Snapshot Audit**
# MAGIC 4. **Partition Evolution**
# MAGIC 5. **Storage File Compaction**

# COMMAND ----------

# DBTITLE 1,Important: Databricks Limitations
# MAGIC %md
# MAGIC ## ⚠️ Important: Databricks Managed Iceberg Limitations
# MAGIC
# MAGIC **This notebook demonstrates Iceberg features within Databricks constraints.**
# MAGIC
# MAGIC Databricks managed Iceberg tables have limitations compared to native Apache Iceberg:
# MAGIC
# MAGIC ### What's NOT Supported:
# MAGIC * ❌ Expression-based partitioning (`months()`, `years()`, `bucket()`)
# MAGIC * ❌ Iceberg metadata tables (`.partitions`, `.snapshots`, `.files`)
# MAGIC * ❌ Native Iceberg partition evolution syntax
# MAGIC * ❌ Direct access to Iceberg table specs
# MAGIC
# MAGIC ### What Databricks Provides Instead:
# MAGIC * ✅ Liquid clustering (automatic partitioning optimization)
# MAGIC * ✅ `DESCRIBE HISTORY` for version tracking
# MAGIC * ✅ `DESCRIBE DETAIL` for table metadata
# MAGIC * ✅ Schema evolution via standard SQL
# MAGIC * ✅ Time travel with `VERSION AS OF` or `TIMESTAMP AS OF`
# MAGIC
# MAGIC **For true native Iceberg features**, you need:
# MAGIC * External Iceberg tables with native Iceberg REST catalog
# MAGIC * OSS Spark with Iceberg extensions (not available on Databricks Serverless)
# MAGIC * Or run on Databricks Classic clusters with Iceberg JARs installed

# COMMAND ----------

# DBTITLE 1,Step 1: Initialize Database
# MAGIC %md
# MAGIC ### Step 1: Initialize Database and Base Table
# MAGIC
# MAGIC **Native Iceberg:** Would use `PARTITIONED BY (months(join_date))` for transform-based partitioning  
# MAGIC **Databricks:** Uses column-based partitioning + liquid clustering (automatic optimization)

# COMMAND ----------

# DBTITLE 1,Create Database and Table
# MAGIC %sql
# MAGIC -- Create new catalog for Iceberg demo
# MAGIC CREATE CATALOG IF NOT EXISTS iceberg_demo;
# MAGIC
# MAGIC -- Create database within the catalog
# MAGIC CREATE DATABASE IF NOT EXISTS iceberg_demo.iceberg_demo_db;
# MAGIC
# MAGIC USE iceberg_demo.iceberg_demo_db;
# MAGIC
# MAGIC -- Establish table specification with Iceberg format
# MAGIC -- Note: Expression-based partitioning like months() is not supported in Databricks managed Iceberg tables
# MAGIC -- Using column-based partitioning instead
# MAGIC CREATE OR REPLACE TABLE employee_demographics (
# MAGIC     emp_id INT,
# MAGIC     name STRING,
# MAGIC     dept_name STRING,
# MAGIC     salary INT,
# MAGIC     join_date DATE,
# MAGIC     performance_score STRING
# MAGIC )
# MAGIC USING iceberg
# MAGIC PARTITIONED BY (join_date)
# MAGIC TBLPROPERTIES ('format-version' = '2');

# COMMAND ----------

# DBTITLE 1,Step 2: Generate Test Data
# MAGIC %md
# MAGIC ### Step 2: Inject Bulk Test Records via PySpark Generator
# MAGIC Generate 10,000 randomized rows across multiple batches to simulate real-world pipeline and create multiple Parquet files.

# COMMAND ----------

# DBTITLE 1,Data Generation Loop
import random
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType

# Schema matching our Iceberg table definition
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

# Loop generates 5 separate batch chunks of 2,000 records each (10,000 total)
for batch_num in range(1, 6):
    batch_data = []
    for i in range(2000):
        emp_id = base_id + (batch_num * 2000) + i
        name = f"{random.choice(first_names)} {random.choice(last_names)}"
        dept = random.choice(departments)
        salary = random.randint(60000, 160000)
        random_days = random.randint(0, 150) # Spreads dates across multiple months
        join_date = (start_date + timedelta(days=random_days)).date()
        score = random.choice(scores)
        batch_data.append((emp_id, name, dept, salary, join_date, score))
    
    # Build DataFrame and append directly into the Iceberg layout
    batch_df = spark.createDataFrame(batch_data, schema=schema)
    batch_df.write.mode("append").insertInto("iceberg_demo.iceberg_demo_db.employee_demographics")
    
print("Successfully loaded 10,000 generated records into the Iceberg Table!")

# COMMAND ----------

# DBTITLE 1,Step 3: Verify Partitioning
# MAGIC %md
# MAGIC ### Step 3: Verify Hidden Partitioning
# MAGIC Iceberg handles partitioning transparently - no need to define physical partition directories or supply calculated partition columns.

# COMMAND ----------

# DBTITLE 1,View Partitions
# MAGIC %sql
# MAGIC -- Show clustering (partitioning) information
# MAGIC -- Note: Databricks managed Iceberg tables use liquid clustering instead of traditional partitioning
# MAGIC DESCRIBE DETAIL employee_demographics;

# COMMAND ----------

# DBTITLE 1,Native Iceberg Metadata Tables
# MAGIC %md
# MAGIC ### Native Iceberg Approach (Reference Only)
# MAGIC
# MAGIC **In a native Iceberg environment**, you would query metadata tables directly:
# MAGIC
# MAGIC ```sql
# MAGIC -- View partition specs
# MAGIC SELECT * FROM employee_demographics.partitions;
# MAGIC
# MAGIC -- View data files
# MAGIC SELECT file_path, partition, record_count, file_size_in_bytes 
# MAGIC FROM employee_demographics.files;
# MAGIC
# MAGIC -- View manifests
# MAGIC SELECT * FROM employee_demographics.manifests;
# MAGIC ```
# MAGIC
# MAGIC **These queries do NOT work in Databricks managed Iceberg** because Unity Catalog uses Delta Lake's metadata layer.

# COMMAND ----------

# DBTITLE 1,Databricks Equivalent: Show Files
# MAGIC %sql
# MAGIC -- Databricks alternative: Query file-level information
# MAGIC SELECT 
# MAGIC   clusteringColumns as partitioning_scheme,
# MAGIC   numFiles as file_count,
# MAGIC   sizeInBytes as total_size_bytes
# MAGIC FROM (DESCRIBE DETAIL employee_demographics);
# MAGIC
# MAGIC -- Count records by clustering key to see data distribution
# MAGIC SELECT 
# MAGIC   join_date,
# MAGIC   COUNT(*) as record_count
# MAGIC FROM employee_demographics
# MAGIC GROUP BY join_date
# MAGIC ORDER BY join_date;

# COMMAND ----------

# DBTITLE 1,Step 4: Schema Evolution
# MAGIC %md
# MAGIC ### Step 4: Row-Level Mutations & Safe Schema Evolution
# MAGIC Demonstrate granular row updates and schema evolution without corrupting historical data.

# COMMAND ----------

# DBTITLE 1,Update Rows and Evolve Schema
# MAGIC %sql
# MAGIC -- 1. Execute a row-level update mutation
# MAGIC UPDATE employee_demographics 
# MAGIC SET salary = 175000 
# MAGIC WHERE emp_id = 2001;
# MAGIC
# MAGIC -- 2. Modify schema layout instantly
# MAGIC ALTER TABLE employee_demographics ADD COLUMNS (is_active BOOLEAN);
# MAGIC ALTER TABLE employee_demographics RENAME COLUMN dept_name TO department;
# MAGIC
# MAGIC -- 3. Ingest a row into our newly evolved column arrangement
# MAGIC INSERT INTO employee_demographics VALUES 
# MAGIC (99999, 'Tony Stark', 'Engineering', 250000, CAST('2026-06-01' AS DATE), 'Excellent', true);
# MAGIC
# MAGIC -- Verify records co-exist seamlessly
# MAGIC SELECT * FROM employee_demographics WHERE emp_id IN (2001, 99999);

# COMMAND ----------

# DBTITLE 1,Step 5: Time Travel
# MAGIC %md
# MAGIC ### Step 5: Time Travel & Historical Snapshot Audit
# MAGIC Query past timelines using Iceberg's immutable snapshot pointers.

# COMMAND ----------

# DBTITLE 1,View Snapshots
# MAGIC %sql
# MAGIC -- Native Iceberg syntax (NOT supported in Databricks):
# MAGIC -- SELECT snapshot_id, committed_at, operation FROM employee_demographics.snapshots;
# MAGIC
# MAGIC -- Databricks equivalent: Use DESCRIBE HISTORY
# MAGIC SELECT 
# MAGIC   version as snapshot_version,
# MAGIC   timestamp as committed_at,
# MAGIC   operation,
# MAGIC   operationMetrics
# MAGIC FROM (DESCRIBE HISTORY employee_demographics)
# MAGIC ORDER BY version DESC;

# COMMAND ----------

# DBTITLE 1,Note: Copy Snapshot ID
# MAGIC %md
# MAGIC *Note: Copy a `version` number from the results above and paste it in the next cell to time travel.*
# MAGIC
# MAGIC **Native Iceberg** uses snapshot IDs, **Databricks** uses version numbers.

# COMMAND ----------

# DBTITLE 1,Time Travel Query
# MAGIC %sql
# MAGIC -- Native Iceberg syntax:
# MAGIC -- SELECT * FROM employee_demographics VERSION AS OF <snapshot_id>;
# MAGIC
# MAGIC -- Databricks syntax: Use version number or timestamp
# MAGIC SELECT * FROM employee_demographics VERSION AS OF 0;  -- Replace 0 with a version from above
# MAGIC
# MAGIC -- Or use timestamp:
# MAGIC -- SELECT * FROM employee_demographics TIMESTAMP AS OF '2026-06-24T16:17:00';

# COMMAND ----------

# DBTITLE 1,Step 6: Partition Evolution
# MAGIC %md
# MAGIC ### Step 6: Partition Evolution
# MAGIC
# MAGIC **⚠️ LIMITATION:** Partition evolution is **NOT supported** in Databricks managed Iceberg tables through SQL.  
# MAGIC You can only evolve partitions via external Iceberg engines using the Iceberg REST Catalog.
# MAGIC
# MAGIC The following cells show the native Iceberg approach for reference only.

# COMMAND ----------

# DBTITLE 1,Drop Partition and Insert
# MAGIC %sql
# MAGIC -- Native Iceberg partition evolution (NOT supported in Databricks managed Iceberg):
# MAGIC -- ALTER TABLE employee_demographics DROP PARTITION FIELD months(join_date);
# MAGIC -- ALTER TABLE employee_demographics ADD PARTITION FIELD days(join_date);
# MAGIC
# MAGIC -- Databricks alternative: Use clustering evolution
# MAGIC -- Note: Clustering columns can be changed but requires table rewrite
# MAGIC -- ALTER TABLE employee_demographics CLUSTER BY (dept_name, join_date);
# MAGIC
# MAGIC -- For this demo, let's just insert a new record
# MAGIC INSERT INTO employee_demographics VALUES 
# MAGIC (88888, 'Bruce Banner', 'Research', 180000, CAST('2026-06-15' AS DATE), 'Good', true);

# COMMAND ----------

# DBTITLE 1,Verify Co-existing File Specs
# MAGIC %md
# MAGIC 🔬 **Verify Co-existing File Specs:** Old Parquet files retain month indices, new data has no partition value.

# COMMAND ----------

# DBTITLE 1,View File Structure
# MAGIC %sql
# MAGIC -- Native Iceberg syntax (NOT supported):
# MAGIC -- SELECT file_path, partition, record_count FROM employee_demographics.files;
# MAGIC
# MAGIC -- Databricks equivalent: Show detailed table info
# MAGIC SELECT 
# MAGIC   format,
# MAGIC   numFiles,
# MAGIC   sizeInBytes,
# MAGIC   clusteringColumns
# MAGIC FROM (DESCRIBE DETAIL employee_demographics);

# COMMAND ----------

# DBTITLE 1,Step 7: Compaction
# MAGIC %md
# MAGIC ### Step 7: Storage Optimization (Compaction)
# MAGIC Compact multiple small files into optimized file groups while queries remain live.

# COMMAND ----------

# DBTITLE 1,Compact and Re-query Files
# MAGIC %sql
# MAGIC -- Native Iceberg compaction syntax (may not work in Databricks):
# MAGIC -- CALL iceberg_demo.system.rewrite_data_files(
# MAGIC --   table => 'employee_demographics',
# MAGIC --   strategy => 'sort',
# MAGIC --   sort_order => 'emp_id ASC'
# MAGIC -- );
# MAGIC
# MAGIC -- Databricks alternative: Use OPTIMIZE for compaction
# MAGIC OPTIMIZE employee_demographics;
# MAGIC
# MAGIC -- Check table details after optimization
# MAGIC SELECT 
# MAGIC   format,
# MAGIC   numFiles,
# MAGIC   sizeInBytes,
# MAGIC   clusteringColumns
# MAGIC FROM (DESCRIBE DETAIL employee_demographics);

# COMMAND ----------

# DBTITLE 1,Summary and Alternatives
# MAGIC %md
# MAGIC ## Summary: Databricks vs Native Iceberg
# MAGIC
# MAGIC ### What Works in Databricks Managed Iceberg:
# MAGIC ✅ **Schema Evolution** - Adding/renaming columns works perfectly  
# MAGIC ✅ **Time Travel** - Using VERSION AS OF or TIMESTAMP AS OF  
# MAGIC ✅ **Row-Level Operations** - UPDATE, DELETE, MERGE supported  
# MAGIC ✅ **Compaction** - OPTIMIZE command for file consolidation  
# MAGIC ✅ **Liquid Clustering** - Automatic partitioning optimization  
# MAGIC
# MAGIC ### What Doesn't Work (Native Iceberg Features):
# MAGIC ❌ **Expression-based partitioning** - `months()`, `years()`, `bucket()`  
# MAGIC ❌ **Metadata tables** - `.partitions`, `.snapshots`, `.files`, `.manifests`  
# MAGIC ❌ **Partition evolution** - Can't change partition specs dynamically  
# MAGIC ❌ **Native Iceberg procedures** - `system.rewrite_data_files()`, etc.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## How to Use True Native Iceberg
# MAGIC
# MAGIC If you need full Iceberg features, you have these options:
# MAGIC
# MAGIC ### Option 1: External Iceberg Tables (Recommended)
# MAGIC 1. Create external storage location (S3, ADLS, GCS)
# MAGIC 2. Register as external location in Unity Catalog
# MAGIC 3. Create external Iceberg tables pointing to that location
# MAGIC 4. Use external Iceberg engines (Spark OSS, Trino, Flink) via Iceberg REST Catalog
# MAGIC
# MAGIC ### Option 2: Databricks Classic Cluster + Iceberg Extensions
# MAGIC ```python
# MAGIC # Not available on Serverless, but works on classic clusters:
# MAGIC # 1. Install Iceberg Spark runtime JAR
# MAGIC # 2. Configure Spark with Iceberg catalog
# MAGIC
# MAGIC from pyspark.sql import SparkSession
# MAGIC
# MAGIC spark = SparkSession.builder \
# MAGIC     .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2") \
# MAGIC     .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
# MAGIC     .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
# MAGIC     .config("spark.sql.catalog.local.type", "hadoop") \
# MAGIC     .config("spark.sql.catalog.local.warehouse", "/tmp/iceberg-warehouse") \
# MAGIC     .getOrCreate()
# MAGIC
# MAGIC # Then you can use native Iceberg syntax:
# MAGIC spark.sql("""
# MAGIC CREATE TABLE local.db.table (
# MAGIC     id INT,
# MAGIC     data STRING,
# MAGIC     event_time TIMESTAMP
# MAGIC )
# MAGIC USING iceberg
# MAGIC PARTITIONED BY (months(event_time))
# MAGIC """)
# MAGIC
# MAGIC # Access metadata tables:
# MAGIC spark.sql("SELECT * FROM local.db.table.snapshots").show()
# MAGIC ```
# MAGIC
# MAGIC ### Option 3: Use OSS Spark with Iceberg
# MAGIC Run Apache Spark locally or on a different platform with full Iceberg support.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Conclusion
# MAGIC
# MAGIC Databricks managed Iceberg is **excellent for production workloads** with automatic optimization and Unity Catalog governance, but has **intentional limitations** that trade some native Iceberg features for better integration with Databricks platform features.
# MAGIC
# MAGIC For **learning and demonstrating true Iceberg features**, consider using external Iceberg tables or running Spark OSS with Iceberg extensions.
