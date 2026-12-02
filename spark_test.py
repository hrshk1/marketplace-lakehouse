from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.master("local[2]")
    # Stops Spark from broadcasting on its own, so the two joins can be compared.
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .getOrCreate()
)

# Practice data made in memory, so no database is needed.
orders = spark.range(1000).withColumn("customer_id", F.col("id") % 10)
customers = spark.range(10).withColumnRenamed("id", "customer_id")

print("\n--- 1. Filter ---")
orders.where(F.col("id") > 500).explain()

print("\n--- 2. Count orders per customer ---")
orders.groupBy("customer_id").count().explain()

print("\n--- 3. Normal join ---")
orders.join(customers, "customer_id").explain()

print("\n--- 4. Broadcast join ---")
orders.join(F.broadcast(customers), "customer_id").explain()

spark.stop()