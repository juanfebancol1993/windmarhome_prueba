# Databricks notebook source
import requests 
from pyspark.sql import types as T
from pyspark.sql import functions as F

# COMMAND ----------

products_url = "https://mnpwhdbcsk.us-east-2.awsapprunner.com/api/products"
headers = {
    'x-api-key': '8yBO1wKiiIbcBT0'
}
response = requests.get(products_url, headers=headers)
products_data = response.json()

print(products_data)

# COMMAND ----------



schema = T.StructType([
    T.StructField("id", T.IntegerType(), False),
    T.StructField("name", T.StringType(), True),
    T.StructField("description", T.StringType(), True),
    T.StructField("price", T.FloatType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("createdAt", T.StringType(), True)
])

products_df = spark.createDataFrame(products_data.get("data"), schema=schema)

display(products_df)

# COMMAND ----------



products_df = products_df.withColumn("normalized_date",
    F.concat_ws("/",
        F.lpad(F.split(F.col("createdAt"), "/")[0], 2, "0"),  # month → mm
        F.lpad(F.split(F.col("createdAt"), "/")[1], 2, "0"),  # day   → dd
        F.split(F.col("createdAt"), "/")[2]                 # year  → yyyy
    )
)

# COMMAND ----------

price_df = (
    products_df
    .withColumn("created_at", F.to_date(F.col("normalized_date"), "MM/dd/yyyy"))
    .withColumn("price", F.round(F.col("price"), 2))
    .drop("createdAt", "normalized_date")
)

display(price_df)

# COMMAND ----------

(
    price_df.write.format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.market.products")
)



# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT 
# MAGIC id,
# MAGIC name,
# MAGIC description,
# MAGIC price,
# MAGIC category,
# MAGIC created_at
# MAGIC  FROM workspace.market.products