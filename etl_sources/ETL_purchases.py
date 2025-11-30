# Databricks notebook source
import requests 
from pyspark.sql import types as T
from pyspark.sql import functions as F

# COMMAND ----------

purchases_url = "https://mnpwhdbcsk.us-east-2.awsapprunner.com/api/purchases"
headers = {
    'x-api-key': '8yBO1wKiiIbcBT0'
}
response = requests.get(purchases_url, headers=headers)
purchases_data = response.json()

print(purchases_data)

# COMMAND ----------

schema = T.StructType([
T.StructField("id", T.StringType(), False),
T.StructField("status", T.StringType(), True),
T.StructField("creditCardType", T.StringType(), True),
T.StructField("purchaseDate", T.StringType(), True),
T.StructField(
                    "products",
                    T.ArrayType(
                        T.StructType(
                            [
                                T.StructField('id', T.IntegerType(), False),
                                T.StructField('discount', T.IntegerType(), False),
                            ]
                        )
                    ),
                    True
                )
])

purchases_df = spark.createDataFrame(purchases_data.get("data"), schema=schema)

display(purchases_df)

# COMMAND ----------

purchases_df = purchases_df.withColumn("normalized_date",
    F.concat_ws("/",
        F.lpad(F.split(F.col("purchaseDate"), "/")[0], 2, "0"),  # month → mm
        F.lpad(F.split(F.col("purchaseDate"), "/")[1], 2, "0"),  # day   → dd
        F.split(F.col("purchaseDate"), "/")[2]                 # year  → yyyy
    )
    ).withColumnRenamed("creditCardType", "credit_card_type")

display(purchases_df)






# COMMAND ----------

purchases_df = purchases_df.withColumn("purchase_date", F.to_date(F.col("normalized_date"), "MM/dd/yyyy")).drop("purchaseDate", "normalized_date")

display(purchases_df)

# COMMAND ----------

purchases_df = purchases_df.select(
    "*", 
    F.explode("products").alias("products_struct"),
    F.col("products_struct.id").alias("product_id"),
    F.col("products_struct.discount").alias("product_discount")
).drop("products", "products_struct")
display(purchases_df)

# COMMAND ----------

products_df = spark.read.table("workspace.market.products")
display(products_df)

# COMMAND ----------

product_prices = products_df.select(
    F.col("id").alias("product_id"),
    "price"
)

display(product_prices)



# COMMAND ----------

purchase_prices = (
    purchases_df.join(
        product_prices, on=["product_id"], how="left"
    )
    .withColumn(
        "total_purchase", 
        F.when(
            F.col('price') > F.col("product_discount"),
            F.col("price") - F.col("product_discount")
        ).otherwise(F.lit(0))
    )
)

display(purchase_prices)




# COMMAND ----------

total_purchases = (
    purchase_prices.groupBy("id", "status", "credit_card_type", "purchase_date")
    .agg(
        F.round(F.sum("total_purchase"), 2).alias("total_d")
    )
    .select(
        "*",
        F.col("total_d").cast(T.FloatType()).alias("total")
    ).drop("total_d")

)

display(total_purchases)

# COMMAND ----------

(
    total_purchases.write.format("delta").mode("overwrite")
    .saveAsTable(f"workspace.market.purchases")
)

# COMMAND ----------

quantity_products = (
    purchases_df.groupBy("id", "product_id")
    .agg(
        F.count("product_id").alias("quantity").cast(T.IntegerType())
    )
)

display(quantity_products)

# COMMAND ----------

quantity_products = quantity_products.withColumnRenamed("id", "purchase_id")
display(quantity_products)

# COMMAND ----------

(
    quantity_products.write.format("delta").mode("overwrite")
    .saveAsTable(f"workspace.market.purchase_products")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.market.purchase_products

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.market.purchases
# MAGIC