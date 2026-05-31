from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp

# -----------------------------
# 1. Create Spark Session
# -----------------------------
spark = SparkSession.builder \
    .appName("Whitehouse Pipeline") \
    .getOrCreate()

# -----------------------------
# 2. Read Data from HDFS
# -----------------------------
df = spark.read.csv("hdfs:///whitehouse_visits.txt", header=False)

# -----------------------------
# 3. Transformation (your logic)
# -----------------------------
visits = df.select(
    col("_c0").alias("lname"),
    col("_c1").alias("fname"),
    col("_c10").alias("time_of_arrival"),
    col("_c11").alias("appt_scheduled_time"),
    col("_c19").alias("visitee"),
    col("_c21").alias("meeting_location"),
    col("_c25").alias("info_comment")
)

# Convert timestamp
visits_ts = visits.withColumn(
    "arrival_ts",
    to_timestamp("time_of_arrival", "M/d/yyyy H:mm")
)

# -----------------------------
# 4. Write Output to HDFS
# -----------------------------
visits_ts.write \
    .mode("overwrite") \
    .orc("hdfs:///whitehouse/wh_visits_orc")

# -----------------------------
# 5. Stop Spark Session
# -----------------------------
spark.stop()
