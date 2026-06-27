from __future__ import annotations

import argparse
import os
import sys
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, round as round_, when

# Keep the Python executable the same on the driver and on Spark workers.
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
            "without UDFs."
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


def main() -> None:
    args = parse_args()

    crime_path_2010 = args.crime_2010 or (
        build_path(args.base_path, DEFAULT_CRIME_2010) if args.base_path else DEFAULT_CRIME_2010
    )
    crime_path_2020 = args.crime_2020 or (
        build_path(args.base_path, DEFAULT_CRIME_2020) if args.base_path else DEFAULT_CRIME_2020
    )

    builder = SparkSession.builder.appName("q1_df_no_udf")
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
            args.base_path, f"Q1_df_{spark.sparkContext.applicationId}"
        )

    if args.input:
        # Single-file override for quick testing.
        print(f"Input Parquet path (single): {args.input}")
        crime_df = spark.read.parquet(args.input)
    else:
        print(f"Crime 2010-2019 path: {crime_path_2010}")
        print(f"Crime 2020-2025 path: {crime_path_2020}")
        # unionByName combines both decades into a single DataFrame for the full dataset.
        crime_df = spark.read.parquet(crime_path_2010).unionByName(
            spark.read.parquet(crime_path_2020), allowMissingColumns=True
        )

    start = perf_counter()

    street_df = (
        crime_df.select(
            col("TIME OCC").alias("time_occ"),
            col("Premis Desc").alias("premis_desc"),
        )
        .filter(col("premis_desc") == "STREET")
        .withColumn(
            "period",
            when(
                (col("time_occ").cast("int") >= 500)
                & (col("time_occ").cast("int") <= 1159),
                lit("Morning"),
            )
            .when(
                (col("time_occ").cast("int") >= 1200)
                & (col("time_occ").cast("int") <= 1659),
                lit("Afternoon"),
            )
            .when(
                (col("time_occ").cast("int") >= 1700)
                & (col("time_occ").cast("int") <= 2059),
                lit("Evening"),
            )
            .otherwise(lit("Night"))
        )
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
