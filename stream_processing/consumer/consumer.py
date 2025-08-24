# import os
# from pyspark.sql import SparkSession
# from pyspark.sql.functions import from_json
# from pyspark.sql.functions import *
# from pyspark.sql.types import *

# TOPIC = "chicagocrimes"

# def quiet_logs(sc):
#   logger = sc._jvm.org.apache.log4j
#   logger.LogManager.getLogger("org"). setLevel(logger.Level.ERROR)
#   logger.LogManager.getLogger("akka").setLevel(logger.Level.ERROR)

# spark = SparkSession \
#     .builder \
#     .appName('Stream Processing') \
#     .getOrCreate()

# quiet_logs(spark)

# df_stream = spark.readStream \
#     .format('kafka') \
#     .option("kafka.bootstrap.servers", "kafka1:19092,kafka2:19092") \
#     .option("subscribe", TOPIC) \
#     .load()


# # Display intermediate results for debugging
# query = df_stream.writeStream \
#     .outputMode("append") \
#     .format("console") \
#     .option("truncate", "false") \
#     .start()

# query.awaitTermination()
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, IntegerType

# Kafka konfiguracija
KAFKA_BROKERS = "kafka1:19092,kafka2:19092"
TOPIC = "chicagocrimes"

# Spark session
spark = SparkSession.builder \
    .appName("ChicagoCrimesStreaming") \
    .getOrCreate()

# Schema za poruke (primer)
schema = StructType() \
    .add("id", IntegerType()) \
    .add("case_number", StringType()) \
    .add("date", StringType()) \
    .add("block", StringType()) \
    .add("primary_type", StringType()) \
    .add("description", StringType()) \
    .add("location_description", StringType()) \
    .add("arrest", StringType()) \
    .add("domestic", StringType()) \
    .add("beat", StringType()) \
    .add("ward", StringType()) \
    .add("community_area", StringType()) \
    .add("fbi_code", StringType()) \
    .add("x_coordinate", StringType()) \
    .add("y_coordinate", StringType()) \
    .add("year", IntegerType()) \
    .add("updated_on", StringType()) \
    .add("latitude", StringType()) \
    .add("longitude", StringType()) \
    .add("location", StringType())

# Čitanje Kafka stream-a
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKERS) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# Parsiranje JSON value iz Kafka
df_parsed = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# SQL upit 1: Broj zločina po tipu
df_count_type = df_parsed.groupBy("primary_type").count()

# SQL upit 2: Zločini gde je izvršen arrest
df_arrests = df_parsed.filter(col("arrest") == "true")

# SQL upit 3: Zločini po godini
df_by_year = df_parsed.groupBy("year").count().orderBy("year")

# Output u konzolu
query_count_type = df_count_type.writeStream.outputMode("complete").format("console").start()
query_arrests = df_arrests.writeStream.outputMode("append").format("console").start()
query_by_year = df_by_year.writeStream.outputMode("complete").format("console").start()

query_count_type.awaitTermination()
query_arrests.awaitTermination()
query_by_year.awaitTermination()




