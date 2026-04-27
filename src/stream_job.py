from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

KAFKA_BROKER    = "kafka:9092"
TOPIC           = "football-matches"
OUTPUT_PATH     = "/home/jovyan/work/outputs/streaming"
CHECKPOINT_PATH = "/home/jovyan/work/checkpoints/stream_job"

spark = (SparkSession.builder
    .appName("ESP_StreamJob")
    .master("spark://spark-master:7077")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("season",     StringType()),
    StructField("date",       StringType()),
    StructField("home_team",  StringType()),
    StructField("away_team",  StringType()),
    StructField("home_goals", IntegerType()),
    StructField("away_goals", IntegerType()),
    StructField("timestamp",  StringType()),
])

df_raw = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load())

df_parsed = (df_raw
    .selectExpr("CAST(value AS STRING) as json_str")
    .withColumn("data", F.from_json(F.col("json_str"), schema))
    .select("data.*")
    .withColumn("home_goals",     F.col("home_goals").cast(IntegerType()))
    .withColumn("away_goals",     F.col("away_goals").cast(IntegerType()))
    .withColumn("total_goals",    F.col("home_goals") + F.col("away_goals"))
    .withColumn("goal_difference", F.col("home_goals") - F.col("away_goals"))
    .withColumn("result",
                F.when(F.col("goal_difference") > 0, "H")
                 .when(F.col("goal_difference") == 0, "D")
                 .otherwise("A"))
    .withColumn("event_time", F.to_timestamp(F.col("timestamp")))
)

df_points = (df_parsed
    .withWatermark("event_time", "10 minutes")
    .withColumn("home_pts",
                F.when(F.col("result") == "H", 3)
                 .when(F.col("result") == "D", 1)
                 .otherwise(0))
    .withColumn("away_pts",
                F.when(F.col("result") == "A", 3)
                 .when(F.col("result") == "D", 1)
                 .otherwise(0))
)

home_pts = (df_points
    .groupBy(F.window("event_time", "10 minutes"), "home_team")
    .agg(F.sum("home_pts").alias("points"),
         F.count("*").alias("games")))

home_goals_agg = (df_parsed
    .withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "10 minutes"), "home_team")
    .agg(F.sum("home_goals").alias("goals_scored")))

q1 = (home_pts.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", OUTPUT_PATH + "/home_points")
    .option("checkpointLocation", CHECKPOINT_PATH + "/home_points")
    .trigger(processingTime="5 seconds")
    .start())

q2 = (home_goals_agg.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", OUTPUT_PATH + "/home_goals")
    .option("checkpointLocation", CHECKPOINT_PATH + "/home_goals")
    .trigger(processingTime="5 seconds")
    .start())

q3 = (df_parsed.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", OUTPUT_PATH + "/matches")
    .option("checkpointLocation", CHECKPOINT_PATH + "/matches")
    .trigger(processingTime="5 seconds")
    .start())

print("Streaming demarre. 3 queries actives.")
spark.streams.awaitAnyTermination(timeout=60)
print("Streaming termine.")
