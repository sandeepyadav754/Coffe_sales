# Databricks notebook source
from pyspark.sql.functions import*
from pyspark.sql  import SparkSession 

# COMMAND ----------

df = spark.read.csv(
    "/Volumes/coffe_sales1/raw_data/v1/Coffe_sales.csv",
    header=True,
    inferSchema=True
)

display(df)

# COMMAND ----------

df.select(col("cash_type")).display()

# COMMAND ----------

df.filter(col("cash_type").isNull()).display()

# COMMAND ----------

df.select(col("money")).display()

# COMMAND ----------

df.filter(col("money").isNull()).display()

# COMMAND ----------

df.select(col("coffee_name")).display()

# COMMAND ----------

df.filter(col("coffee_name").isNull()).display()

# COMMAND ----------

# DBTITLE 1,Cell 9
df.filter(col("money").isin()).display()

# COMMAND ----------

df.sort(col("money").desc()).display()

# COMMAND ----------

df.sort(col("hour_of_day").asc()).display()

# COMMAND ----------

df.dropDuplicates().display()

# COMMAND ----------

df.select(col("coffee_name")).display()

# COMMAND ----------

# DBTITLE 1,Cell 14
df.dropDuplicates(["coffee_name"]).display()

# COMMAND ----------

df.select(col("coffee_name")).display()

# COMMAND ----------

df.distinct().display()

# COMMAND ----------

df.dropna("all").display()

# COMMAND ----------

df.fillna("all").display()

# COMMAND ----------

df.groupby("coffee_name").agg(sum("money")).display()

# COMMAND ----------

df.groupby("coffee_name").agg(avg("money")).display()

# COMMAND ----------

# DBTITLE 1,Cell 21
df.alias("a").join(df.alias("b"), col("a.hour_of_day") == col("b.money"), "inner").display()

# COMMAND ----------

df.display()

# COMMAND ----------

df2=df

# COMMAND ----------

df2.display()

# COMMAND ----------

df.display()

# COMMAND ----------

# DBTITLE 1,Cell 25
df2.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("coffe_sales1.gold1.coffe_sales")