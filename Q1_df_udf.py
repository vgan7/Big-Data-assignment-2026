from __future__ import annotations

import argparse
import os
import sys
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, round as round_, udf
from pyspark.sql.types import StringType


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

DEFAULT_CRIME_2010 = "data/LA_Crime_Data_2010_2019.parquet"
DEFAULT_CRIME_2020 = "data/LA_Crime_Data_2020_2025.parquet"


def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run Query 1 on Parquet crime data using a DataFrame implementation "
            "with a UDF."
        )
    )
    parser.add_argument(
        "--base-path",
        help="Base path used to build the default crime dataset locations.",
    )
    parser.add_argument(
        "--crime-2010",
        help="Path to the 2010-2019 crime Parquet dataset.",
    )
    parser.add_argument(
        "--crime-2020",
        help="Path to the 2020-2025 crime Parquet dataset.",
    )
    parser.add_argument(
        "--input",
        help="Single Parquet path for quick testing (replaces the union of both datasets).",
    )
    parser.add_argument(
        "--master",
        help="Optional Spark master.",
    )
    parser.add_argument(
        "--output",
        help="Optional output path for the result.",
    )
    return parser.parse_args()


def classify_period(time_occ):
    if time_occ is None:
        return "Night"
    t = int(time_occ)
    if 500 <= t <= 1159:
        return "Morning"
    if 1200 <= t <= 1659:
        return "Afternoon"
    if 1700 <= t <= 2059:
        return "Evening"
    return "Night"


def main() -> None:
    args = parse_args()

    crime_path_2010 = args.crime_2010 or (
        build_path(args.base_path, DEFAULT_CRIME_2010) if args.base_path else DEFAULT_CRIME_2010
    )
    crime_path_2020 = args.crime_2020 or (
        build_path(args.base_path, DEFAULT_CRIME_2020) if args.base_path else DEFAULT_CRIME_2020
    )

    builder = SparkSession.builder.appName("q1_df_udf")
    # Local files imply local mode; remote URIs let spark-submit decide the cluster settings.
    if args.master:
        builder = builder.master(args.master)
        if args.master.startswith("local"):
            builder = builder.config("spark.submit.deployMode", "client")
    elif "://" not in crime_path_2010:
        builder = builder.master("local[*]").config("spark.submit.deployMode", "client")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    output_path = args.output
    if output_path is None and args.base_path:
        output_path = build_path(
            args.base_path, f"Q1_df_udf_{spark.sparkContext.applicationId}"
        )

    if args.input:
        
        print(f"Input Parquet path (single): {args.input}")
        crime_df = spark.read.parquet(args.input)
    else:
        print(f"Crime 2010-2019 path: {crime_path_2010}")
        print(f"Crime 2020-2025 path: {crime_path_2020}")
        # unionByName combines both decades into a single DataFrame for the full dataset.
        crime_df = spark.read.parquet(crime_path_2010).unionByName(
            spark.read.parquet(crime_path_2020), allowMissingColumns=True
        )

    
    classify_period_udf = udf(classify_period, StringType())

    start = perf_counter()
    street_df = (
        crime_df.select(
            col("TIME OCC").alias("time_occ"),
            col("Premis Desc").alias("premis_desc"),
        )
        .filter(col("premis_desc") == "STREET")
        .withColumn("period", classify_period_udf(col("time_occ")))
    )

    total_street = street_df.count()
    if total_street == 0:
        print("No STREET records found.")
        spark.stop()
        return

    q1_df = (
        street_df.groupBy("period")
        .count()
        .withColumn(
            "percentage",
            round_(col("count") / lit(total_street) * 100, 2),
        )
        .orderBy(col("percentage").desc(), col("period"))
    )
    result = q1_df.collect()
    elapsed = perf_counter() - start

    print(f"Elapsed: {elapsed:.4f}s")
    for row in result:
        print(f"{row.period}: count={row['count']}, percentage={row.percentage}%")

    if output_path:
        if "://" in output_path:
            q1_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path)
        else:
            q1_df.write.mode("overwrite").option("header", "true").csv(output_path)
        print(f"Saved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
