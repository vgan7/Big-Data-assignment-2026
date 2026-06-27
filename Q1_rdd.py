from __future__ import annotations

import argparse
import csv
import os
import sys
from time import perf_counter

from pyspark.sql import SparkSession


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

DEFAULT_INPUT_1 = (
    "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data/"
    "LA_Crime_Data/LA_Crime_Data_2010_2019.csv"
)
DEFAULT_INPUT_2 = (
    "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data/"
    "LA_Crime_Data/LA_Crime_Data_2020_2025.csv"
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Query 1 on crime CSV datasets using the RDD API."
    )
    parser.add_argument(
        "--input1",
        default=DEFAULT_INPUT_1,
        help="First crime CSV dataset path.",
    )
    parser.add_argument(
        "--input2",
        default=DEFAULT_INPUT_2,
        help="Second crime CSV dataset path.",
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


def classify_period(time_occ: str | int | None) -> str:
    if time_occ is None:
        return "Night"
    try:
        t = int(str(time_occ).strip())
    except (TypeError, ValueError):
        return "Night"

    if 500 <= t <= 1159:
        return "Morning"
    if 1200 <= t <= 1659:
        return "Afternoon"
    if 1700 <= t <= 2059:
        return "Evening"
    return "Night"


def write_local_text_output(
    output_path: str,
    rows: list[tuple[str, int, float]],
) -> None:
    os.makedirs(output_path, exist_ok=True)
    output_file = os.path.join(output_path, "part-00000")
    with open(output_file, "w", encoding="utf-8") as file_handle:
        for period, count, percentage in rows:
            file_handle.write(f"{period}, {count}, {percentage}\n")


def get_header_map(header_line: str) -> dict[str, int]:
    return {
        name: index for index, name in enumerate(next(csv.reader([header_line])))
    }


def skip_header_partition(partition_index: int, iterator):
    if partition_index == 0:
        next(iterator, None)
    for row in iterator:
        yield row


def build_records(rdd, header_map: dict[str, int]):
    max_index = max(header_map.values())

    def parse_line(line: str):
        row = next(csv.reader([line]))
        if len(row) <= max_index:
            return None
        return row

    return (
        rdd.mapPartitionsWithIndex(skip_header_partition)
        .map(parse_line)
        .filter(lambda row: row is not None)
    )


def main() -> None:
    args = parse_args()

    builder = SparkSession.builder.appName("Q1 RDD")
    if args.master:
        builder = builder.master(args.master)
        if args.master.startswith("local"):
            builder = builder.config("spark.submit.deployMode", "client")

    spark = builder.getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    print(f"Input 1: {args.input1}")
    print(f"Input 2: {args.input2}")

    start = perf_counter()

    rdd1 = sc.textFile(args.input1)
    rdd2 = sc.textFile(args.input2)

    header_line = rdd1.first()
    header_map = get_header_map(header_line)

    parsed1 = build_records(rdd1, header_map)
    parsed2 = build_records(rdd2, header_map)

    time_idx = header_map["TIME OCC"]
    premis_idx = header_map["Premis Desc"]

    street_records = (
        parsed1.union(parsed2)
        .map(lambda row: (row[time_idx], row[premis_idx]))
        .filter(lambda row: row[1] == "STREET")
        .map(lambda row: (classify_period(row[0]), 1))
        .cache()
    )

    total_street = street_records.count()
    if total_street == 0:
        print("No STREET records found.")
        spark.stop()
        return

    period_counts = (
        street_records.reduceByKey(lambda a, b: a + b)
        .map(
            lambda item: (
                item[0],
                item[1],
                round(item[1] / total_street * 100, 2),
            )
        )
        .sortBy(lambda item: (-item[2], item[0]))
    )

    result = period_counts.collect()
    elapsed = perf_counter() - start

    print(f"Elapsed: {elapsed:.4f}s")
    for period, count, percentage in result:
        print(f"{period}: count={count}, percentage={percentage}%")

    if args.output:
        if "://" in args.output:
            sc.parallelize(result, 1).saveAsTextFile(args.output)
        else:
            write_local_text_output(args.output, result)
        print(f"Saved output to: {args.output}")

    spark.stop()


if __name__ == "__main__":
    main()
