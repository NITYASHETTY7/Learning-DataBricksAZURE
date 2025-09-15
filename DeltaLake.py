# Databricks notebook source
# MAGIC %run "/databricksDEMO/MeraNotebookHaiYe"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delta Lake

# COMMAND ----------

df_sales.write.format('delta')\
      .mode('append') \
      .option('path','abfss://destinationnn@dbstorageaccount7.dfs.core.windows.net/Sales')\
      .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Managed Vs External Delta Tables

# COMMAND ----------

# MAGIC %md
# MAGIC **Database**

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE DATABASE salesDB007;

# COMMAND ----------

# MAGIC %md
# MAGIC Managed

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE salesDB007.managedtable (
# MAGIC  id INT,
# MAGIC  name STRING,
# MAGIC  marks INT
# MAGIC )
# MAGIC USING DELTA

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO salesDB007.managedtable VALUES
# MAGIC (1,'aa',300),
# MAGIC (2,'bb',500),
# MAGIC (3,'cc',230),
# MAGIC (4,'dd',100)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * from salesDB007.managedtable

# COMMAND ----------

# MAGIC %md
# MAGIC External Table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE salesDB1.externaltable
# MAGIC (
# MAGIC   id INT ,
# MAGIC   name STRING,
# MAGIC   marks INT
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://destinationnn@dbstorageaccount7.dfs.core.windows.net/Salessss/exttable'

# COMMAND ----------

# MAGIC %md
# MAGIC **CRUD**

# COMMAND ----------

# MAGIC %md
# MAGIC INSERT

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO salesDB007.managedtable VALUES
# MAGIC (5,'EE',200),
# MAGIC (6,'FF',400),
# MAGIC (7,'GG',100)
# MAGIC ;
# MAGIC SELECT * from salesDB007.managedtable

# COMMAND ----------

# MAGIC %md
# MAGIC DELETE

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM salesDB007.managedtable 
# MAGIC WHERE id=7
# MAGIC     
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM salesDB007.managedtable

# COMMAND ----------

# MAGIC %md
# MAGIC DATA VISIONING

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY salesDb007.managedtable

# COMMAND ----------

# MAGIC %md
# MAGIC TIME TRAVEL

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE salesDB007.managedtable TO VERSION AS OF 2;

# COMMAND ----------

# MAGIC %md
# MAGIC OPTIMIZATION

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE salesDB007.managedtable

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM salesDB007.managedtable

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE salesDB007.managedtable ZORDER BY(id)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from salesDB007.managedtable

# COMMAND ----------

# MAGIC %md
# MAGIC ### AUTO LOADER
# MAGIC **Streaming Databrick**

# COMMAND ----------

df = spark.readStream.format('cloudFiles')\
        .option('cloudFiles.format','parquet')\
        .option('cloudFiles.schemalocation','abfss://aldestination@dbstorageaccount7.dfs.core.windows.net/checkpoint')\
        .load('abfss://alsource@dbstorageaccount7.dfs.core.windows.net')

# COMMAND ----------

df.writeStream.format('delta')\
    .option('checkpointLocation','abfss://aldestination@dbstorageaccount7.dfs.core.windows.net/checkpoint')\
    .trigger(processingTime='10 seconds')\
    .start('abfss://aldestination@dbstorageaccount7.dfs.core.windows.net/data')