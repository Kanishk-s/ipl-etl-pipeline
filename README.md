# IPL Data ETL Pipeline

## Overview
An end-to-end ETL pipeline analyzing IPL cricket data using PySpark — 
built to simulate an AWS Glue data engineering workflow.

## Tools Used
- PySpark 4.0
- Google Colab
- AWS Glue (simulated structure)
- Parquet format for output

## Dataset
- 1,095 IPL matches (2007-2024)
- 260,920 ball by ball deliveries

## Key Insights
- Toss impact is minimal — toss winner wins only 50.59% of matches
- Mumbai Indians are most successful team with 144 wins
- Virat Kohli leads all time runs with 8,014 runs
- Yuzvendra Chahal leads wickets with 205
- Chasing teams win more often than batting first teams

## Pipeline Structure
- **Extract** — Load raw CSV data into Spark DataFrames
- **Transform** — Clean, enrich and analyze using PySpark
- **Load** — Save results as Parquet files (S3 in production)

## Files
- `ipl_etl_pipeline.py` — Main PySpark ETL script
- `matches.csv` — Raw match data
- `deliveries.csv` — Raw ball by ball data

## AWS Glue Equivalent
In production this pipeline would use:
- GlueContext instead of SparkSession
- S3 buckets instead of local files
- Glue Data Catalog for schema management
- Triggers for automated scheduling
