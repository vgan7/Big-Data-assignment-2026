from __future__ import annotations

import argparse
import os
import sys
from time import perf_counter

from pyspark.sql import SparkSession


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

HDFS_ROOT = "hdfs://hdfs-namenode.default.svc.cluster.local:9000"


DATASETS = {
    "LA_Crime_Data_2010_2019": (
        f"{HDFS_ROOT}/data/LA_Crime_Data/LA_Crime_Data_2010_2019.csv",
        ",",
    ),
    "LA_Crime_Data_2020_2025": (
        f"{HDFS_ROOT}/data/LA_Crime_Data/LA_Crime_Data_2020_2025.csv",
        ",",
    ),
    "LA_Police_Stations": (
        f"{HDFS_ROOT}/data/LA_Police_Stations.csv",
        ",",
    ),
    "LA_income_2021": (
        f"{HDFS_ROOT}/data/LA_income_2021.csv",
        ";",
    ),
}


def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Convert all LA assignment CSV datasets to Parquet format.",
    )
    parser.add_argument(
        "--base-path",
        help=(
            "Output base path for Parquet files. "
            "Parquet files are written to <base-path>/data/<name>.parquet."
        ),
    )
    parser.add_argument("--master", help="Optional Spark master.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    builder = SparkSession.builder.appName("Convert assignment CSVs to Parquet")
    if args.master:
        builder = builder.master(args.master)
        if args.master.startswith("local"):
            builder = builder.config("spark.submit.deployMode", "client")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    base_path = args.base_path or f"{HDFS_ROOT}/user/vassilisganetsos"

    for stem, (input_path, delimiter) in DATASETS.items():
        output_path = build_path(base_path, f"data/{stem}.parquet")
        start = perf_counter()

        df = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .option("delimiter", delimiter)
            .csv(input_path)
        )
        row_count = df.count()
        df.write.mode("overwrite").parquet(output_path)
        elapsed = perf_counter() - start

        print(
            f"Converted {stem}.csv -> {output_path} in {elapsed:.3f}s "
            f"({row_count} rows)"
        )

    spark.stop()


if __name__ == "__main__":
    main()
