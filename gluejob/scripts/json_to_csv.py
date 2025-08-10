import sys
import json
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# ---- Get Glue job arguments ----
args = getResolvedOptions(sys.argv, ["JOB_NAME", "config_path"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# ---- Read config file from S3 ----
config_df = spark.read.text(args["config_path"])
config_json = json.loads("\n".join([row.value for row in config_df.collect()]))

source_path = config_json["source_path"]
target_path = config_json["target_path"]
source_format = config_json["source_format"]
target_format = config_json["target_format"]

# ---- Read nested JSON ----
df = spark.read.format(source_format).load(source_path)

# ---- Flatten JSON ----
# Explode items array so each product is in its own row
df_flat = (
    df.withColumn("item", F.explode("items"))
      .withColumn("product_id", F.col("item.product_id"))
      .withColumn("quantity", F.col("item.quantity"))
      .withColumn("price", F.col("item.price"))
      .withColumn("customer_id", F.col("customer.id"))
      .withColumn("customer_name", F.col("customer.name"))
      .withColumn("customer_email", F.col("customer.email"))
      .drop("items", "item", "customer")
)

# ---- Write to CSV ----
(df_flat
    .coalesce(1)  # Optional: Write as a single file
    .write
    .mode("overwrite")
    .format(target_format)
    .option("header", "true")
    .save(target_path)
)

job.commit()
