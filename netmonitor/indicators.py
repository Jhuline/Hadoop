"""Compute connectivity indicators from a complete Kafka snapshot."""
import sys

from pyspark.sql import SparkSession, functions as F

topic, output = sys.argv[1:3]
spark = SparkSession.builder.appName("NetMonitor").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
schema = "probe_id LONG, country STRING, connected BOOLEAN, ipv6_works BOOLEAN, captured_at_utc STRING"
events = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", topic)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), schema).alias("probe"))
    .select("probe.*")
    .dropna(subset=["probe_id", "country", "connected", "captured_at_utc"])
    .dropDuplicates(["country", "probe_id"])
)
counts = events.groupBy("captured_at_utc", "country").agg(
    F.count("*").alias("probes"),
    F.sum(F.when(F.col("connected"), 1).otherwise(0)).alias("connected_probes"),
    F.sum(F.when(F.col("connected") & F.col("ipv6_works").isNotNull(), 1).otherwise(0)).alias("ipv6_evaluated"),
    F.sum(F.when(F.col("connected") & F.col("ipv6_works"), 1).otherwise(0)).alias("ipv6_working"),
)
indicators = (
    counts.withColumn("connected_pct", F.round(100.0 * F.col("connected_probes") / F.col("probes"), 2))
    .withColumn("ipv6_working_pct", F.when(F.col("ipv6_evaluated") > 0,
                F.round(100.0 * F.col("ipv6_working") / F.col("ipv6_evaluated"), 2)))
    .cache()
)
if indicators.count() == 0:
    raise RuntimeError("No valid events in Kafka topic " + topic)
indicators.orderBy("country").show(truncate=False)
indicators.coalesce(1).write.mode("errorifexists").json(output)
spark.stop()
