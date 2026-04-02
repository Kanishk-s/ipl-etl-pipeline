
# IPL Data ETL Pipeline
# Simulating AWS Glue Job Structure
# Tools: PySpark, Python

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, when, round as spark_round,
    sum as spark_sum, desc
)

# INITIALIZE SPARK SESSION (In AWS Glue this would be GlueContext)
spark = SparkSession.builder \
    .appName("IPL_ETL_Pipeline") \
    .getOrCreate()

# ============================================================
# EXTRACT — Load raw data
# ============================================================
matches = spark.read.csv("matches.csv", header=True, inferSchema=True)
deliveries = spark.read.csv("deliveries.csv", header=True, inferSchema=True)

print(f"Matches loaded: {matches.count()} rows")
print(f"Deliveries loaded: {deliveries.count()} rows")

# ============================================================
# TRANSFORM — Clean and enrich data
# ============================================================

# Clean matches
matches_clean = matches.select(
    "id", "season", "city", "venue",
    "team1", "team2", "toss_winner",
    "toss_decision", "winner", "result",
    "player_of_match"
).withColumn(
    "toss_won_match",
    when(col("toss_winner") == col("winner"), "Yes").otherwise("No")
)

# Toss impact
toss_impact = matches_clean.groupBy("toss_won_match") \
    .agg(count("id").alias("total_matches")) \
    .withColumn("percentage",
        spark_round(col("total_matches") / matches_clean.count() * 100, 2))

# Team win rates
team_wins = matches_clean.groupBy("winner") \
    .agg(count("id").alias("total_wins")) \
    .filter(col("winner").isNotNull()) \
    .orderBy(desc("total_wins")) \
    .limit(10)

# Top batsmen
top_batsmen = deliveries.groupBy("batter") \
    .agg(
        spark_sum("batsman_runs").alias("total_runs"),
        count("ball").alias("balls_faced")
    ) \
    .withColumn("strike_rate",
        spark_round(col("total_runs") / col("balls_faced") * 100, 2)) \
    .orderBy(desc("total_runs")) \
    .limit(10)

# Top bowlers
top_bowlers = deliveries.filter(col("is_wicket") == 1) \
    .filter(~col("dismissal_kind").isin(
        ["run out", "retired hurt", "obstructing the field"])) \
    .groupBy("bowler") \
    .agg(count("is_wicket").alias("total_wickets")) \
    .orderBy(desc("total_wickets")) \
    .limit(10)

# Season stats
season_stats = matches_clean.groupBy("season") \
    .agg(
        count("id").alias("total_matches"),
        count(when(col("toss_won_match") == "Yes", 1)).alias("toss_wins"),
        count(when(col("result") == "runs", 1)).alias("batting_first_wins"),
        count(when(col("result") == "wickets", 1)).alias("chasing_wins")
    ) \
    .orderBy("season")

# ============================================================
# LOAD — Save as Parquet (In AWS Glue this goes to S3)
# ============================================================
matches_clean.write.parquet("ipl_matches_clean.parquet", mode="overwrite")
top_batsmen.write.parquet("ipl_top_batsmen.parquet", mode="overwrite")
top_bowlers.write.parquet("ipl_top_bowlers.parquet", mode="overwrite")
season_stats.write.parquet("ipl_season_stats.parquet", mode="overwrite")

print("ETL Pipeline Complete!")
print(f"Matches processed: {matches_clean.count()}")
print(f"Deliveries processed: {deliveries.count()}")
