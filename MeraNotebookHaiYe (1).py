# Databricks notebook source
# MAGIC %md
# MAGIC ## Getting Started..

# COMMAND ----------

data = [(1,'aa',30),(2,'bb',20),(3,'cc',10)]
myschema = "id int, name string, marks int" #creating schema(columns name and datatypes)
df = spark.createDataFrame(data,schema=myschema)  #creating dataframe(a table used for data analysis)

# COMMAND ----------

#to display dataframe
display(df)

# COMMAND ----------


spark.conf.set("fs.azure.account.auth.type.dbstorageaccount7.dfs.core.windows.net", "OAuth")
spark.conf.set("fs.azure.account.oauth.provider.type.dbstorageaccount7.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set("fs.azure.account.oauth2.client.id.dbstorageaccount7.dfs.core.windows.net", "db11")
spark.conf.set("fs.azure.account.oauth2.client.secret.dbstorageaccount7.dfs.core.windows.net", "OXI8Q")
spark.conf.set("fs.azure.account.oauth2.client.endpoint.dbstorageaccount7.dfs.core.windows.net", "https://login.microsoftonline.com/oauth2/token")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Databricks Utilities

# COMMAND ----------

dbutils.fs.ls("abfss://sourceee@dbstorageaccount7.dfs.core.windows.net")

# COMMAND ----------

dbutils.widgets.text("provide-name","default")

# COMMAND ----------

var = dbutils.widgets.get("provide-name")
var

# COMMAND ----------

dbutils.secrets.list(scope="nityascope")

# COMMAND ----------

dbutils.secrets.get(scope="nityascope",key="app-secret")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Reading

# COMMAND ----------

df_sales = (
    spark.read.format("csv")\
        .option("header",True)\
        .option("inferSchema", True)\
        .load("abfss://sourceee@dbstorageaccount7.dfs.core.windows.net/")
)


# COMMAND ----------

display(df_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC - PySpark

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

df_sales.withColumn('Item_Type' ,split(col('Item_Type'), ' ')).display()

# COMMAND ----------

df_sales.withColumn('flag',lit(var)).display()

# COMMAND ----------

df_sales.withColumn('Item_Visibility',col("Item_Visibility").cast(StringType())).display()