import os
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, StringType
from pyspark.ml import PipelineModel
import pymongo

spark_ver = pyspark.__version__
spark = SparkSession.builder \
    .appName("Tiki_Realtime_Alerts") \
    .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{spark_ver}") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
sentiment_model = PipelineModel.load("sentiment_lr_model")

schema = StructType([
    StructField("review_id", LongType()),
    StructField("product_id", LongType()),
    StructField("rating", IntegerType()),
    StructField("text", StringType()),
    StructField("created_at", LongType())
])

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "tiki-reviews") \
    .option("startingOffsets", "earliest") \
    .load()

parsed_stream = raw_stream.select(
    F.from_json(F.col("value").cast("string"), schema).alias("data")
).select("data.*") \
 .withColumn("clean_text", F.lower(F.col("text"))) \
 .withColumn("event_time", F.current_timestamp())

scored_stream = sentiment_model.transform(parsed_stream)

alerts_stream = scored_stream \
    .filter(F.col("prediction") == 0.0) \
    .groupBy(
        F.window("event_time", "2 minutes", "1 minute"),
        F.col("product_id")
    ).agg(F.count("review_id").alias("negative_count")) \
    .filter(F.col("negative_count") >= 2)

def write_to_mongo(batch_df, batch_id):
    records = batch_df.select(
        F.col("window.start").cast("string").alias("window_start"),
        F.col("window.end").cast("string").alias("window_end"),
        "product_id",
        "negative_count"
    ).toPandas().to_dict("records")
    
    if records:
        client = pymongo.MongoClient("mongodb://localhost:27017/")
        db = client["tiki_bigdata"]
        db["realtime_alerts"].insert_many(records)
        print(f"[Batch {batch_id}] Đã đẩy {len(records)} cảnh báo vào MongoDB!")

query = alerts_stream.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_mongo) \
    .start()

query.awaitTermination()