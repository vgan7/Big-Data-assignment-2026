from __future__ import annotations

import argparse
import os
import sys
from time import perf_counter

from pyspark.sql import SparkSession


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

DEFAULT_CRIME_2010 = "data/LA_Crime_Data_2010_2019.parquet"
DEFAULT_CRIME_2020 = "data/LA_Crime_Data_2020_2025.parquet"


def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run Query 2 on Parquet crime data using Spark SQL."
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

    builder = SparkSession.builder.appName("Q2 SQL execution")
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
            args.base_path, f"Q2_sql_{spark.sparkContext.applicationId}"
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

    
    crime_df.createOrReplaceTempView("crime_data")

    start = perf_counter()

    query = """
        WITH monthly_counts AS (
            SELECT
                YEAR(CAST(to_timestamp(`Date Rptd`, 'yyyy MMM dd hh:mm:ss a') AS TIMESTAMP)) AS year,
                MONTH(CAST(to_timestamp(`Date Rptd`, 'yyyy MMM dd hh:mm:ss a') AS TIMESTAMP)) AS month,
                COUNT(*) AS crime_total
            FROM crime_data
            WHERE `Date Rptd` IS NOT NULL
            GROUP BY
                YEAR(CAST(to_timestamp(`Date Rptd`, 'yyyy MMM dd hh:mm:ss a') AS TIMESTAMP)),
                MONTH(CAST(to_timestamp(`Date Rptd`, 'yyyy MMM dd hh:mm:ss a') AS TIMESTAMP))
        ),
        ranked AS (
            SELECT
                year,
                month,
                crime_total,
                RANK() OVER (
                    PARTITION BY year
                    ORDER BY crime_total DESC, month ASC
                ) AS ranking
            FROM monthly_counts
        )
        SELECT
            year,
            month,
            crime_total,
            ranking
        FROM ranked
        WHERE ranking <= 3
        ORDER BY year ASC, crime_total DESC, ranking ASC
    """

    result_df = spark.sql(query)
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
