from __future__ import annotations

import argparse
import os
import sys
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, rank, to_date, year
from pyspark.sql.window import Window


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

DEFAULT_CRIME_2010 = "data/LA_Crime_Data_2010_2019.parquet"
DEFAULT_CRIME_2020 = "data/LA_Crime_Data_2020_2025.parquet"


def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run Query 2 on Parquet crime data using the DataFrame API with "
            "window functions."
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

    builder = SparkSession.builder.appName("Q2 DataFrame execution")
    .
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
            args.base_path, f"Q2_df_{spark.sparkContext.applicationId}"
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

    start = perf_counter()

    prepared_df = (
        crime_df.select(
            to_date(col("Date Rptd"), "yyyy MMM dd hh:mm:ss a").alias("date_rptd")
        )
        .filter(col("date_rptd").isNotNull())
        .withColumn("year", year("date_rptd"))
        .withColumn("month", month("date_rptd"))
        .groupBy("year", "month")
        .count()
        .withColumnRenamed("count", "crime_total")
    )

    window_spec = Window.partitionBy("year").orderBy(
        col("crime_total").desc(), col("month").asc()
    )

    result_df = (
        prepared_df.withColumn("ranking", rank().over(window_spec))
        .filter(col("ranking") <= 3)
        .select(
            col("year").cast("int"),
            col("month").cast("int"),
            col("crime_total").cast("long"),
            col("ranking").cast("int"),
        )
        .orderBy(col("year").asc(), col("crime_total").desc(), col("ranking").asc())
    )

    result = result_df.collect()
    elapsed = perf_counter() - start

    print(f"Elapsed: {elapsed:.4f}s")
    for row in result:
        print(
            f"year={row.year}, month={row.month}, crime_total={row.crime_total}, "
            f"ranking={row.ranking}"
        )

    if output_path:
        if "://" in output_path:
            result_df.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)
        else:
            result_df.write.mode("overwrite").option("header", True).csv(output_path)
        print(f"Saved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
