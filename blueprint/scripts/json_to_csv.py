import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from awsglue.utils import getResolvedOptions
import pyspark.sql.functions as F

# Get params
args = getResolvedOptions(sys.argv, ['input_path', 'output_path'])
input_path = args['input_path']
output_path = args['output_path']

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Read JSON from S3
df = spark.read.json(input_path)

# Flatten structure
df_flat = df.withColumn("customer_id", F.col("customer.id")) \
    .withColumn("customer_name", F.col("customer.name")) \
    .withColumn("customer_email", F.col("customer.email")) \
    .withColumn("item", F.explode("items")) \
    .withColumn("product_id", F.col("item.product_id")) \
    .withColumn("quantity", F.col("item.quantity")) \
    .withColumn("price", F.col("item.price")) \
    .drop("customer", "items", "item")

# Write as CSV
df_flat.write.mode("overwrite").option("header", "true").csv(output_path)
