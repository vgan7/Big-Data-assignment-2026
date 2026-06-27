from __future__ import annotations

import argparse
import json
import os
import sys
from time import perf_counter

from pyspark.sql import SparkSession

# Keep the Python executable the same on the driver and on Spark workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

DEFAULT_GEOJSON = (
    "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data/"
    "LA_Census_Blocks_2020.geojson"
)
DEFAULT_INCOME = (
    "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/vassilisganetsos/"
    "data/LA_income_2021.parquet"
)


def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def _parse_income(value) -> float | None:
    if value is None:
        return None
    try:
        return float(str(value).replace("$", "").replace(",", "").strip())
    except ValueError:
        return None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run Query 3 on Census + income data using the RDD API."
        )
    )
    parser.add_argument(
        "--base-path",
        help="Base path used to resolve default outputs if needed.",
    )
    parser.add_argument(
        "--master",
        help="Optional Spark master.",
    )
    parser.add_argument(
        "--output",
        help="Optional output path for the result.",
    )
    parser.add_argument(
        "--geojson",
        default=DEFAULT_GEOJSON,
        help="Path to the GeoJSON census dataset.",
    )
    parser.add_argument(
        "--income",
        default=DEFAULT_INCOME,
        help="Path to the income Parquet dataset.",
    )
    return parser.parse_args()


def write_local_text_output(
    output_path: str,
    rows: list[tuple[str, int, float]],
) -> None:
    os.makedirs(output_path, exist_ok=True)
    output_file = os.path.join(output_path, "part-00000")
    with open(output_file, "w", encoding="utf-8") as file_handle:
        for zip_code, total_population, per_capita in rows:
            file_handle.write(
                f"{zip_code}, {total_population}, {per_capita}\n"
            )


def main() -> None:
    args = parse_args()

    builder = SparkSession.builder.appName("Q3 RDD execution")
    # Local files imply local mode; remote URIs let spark-submit decide the cluster settings.
    if args.master:
        builder = builder.master(args.master)
        if args.master.startswith("local"):
            builder = builder.config("spark.submit.deployMode", "client")
    elif "://" not in args.geojson:
        builder = builder.master("local[*]").config("spark.submit.deployMode", "client")

    spark = builder.getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    print(f"GeoJSON path: {args.geojson}")
    print(f"Income path: {args.income}")

    output_path = args.output
    if output_path is None and args.base_path:
        output_path = build_path(
            args.base_path, f"Q3_rdd_{sc.applicationId}"
        )

    start = perf_counter()

    geo_rdd = (
        sc.wholeTextFiles(args.geojson)
        .map(lambda item: json.loads(item[1]))
        .flatMap(lambda doc: doc.get("features", []))
    )

    # Each census block emits (zip_code, (population, housing)); reduceByKey sums both.
    population_rdd = (
        geo_rdd.map(lambda feature: feature.get("properties", {}))
        .filter(lambda props: props.get("ZCTA20") is not None)
        .map(
            lambda props: (
                str(props["ZCTA20"]),
                (
                    int(float(props.get("POP20", 0))),
                    int(float(props.get("HOUSING20", 0))),
                ),
            )
        )
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    )

    # Read income from Parquet via a DataFrame first, then convert to a keyed RDD.
    # Some rows have non-numeric income strings (e.g. "No 2021 estimate (...)"); skip them.
    income_rdd = (
        spark.read.parquet(args.income)
        .rdd
        .filter(lambda row: row["Zip Code"] is not None)
        .map(
            lambda row: (
                str(row["Zip Code"]).strip(),
                _parse_income(row["Estimated Median Income"]),
            )
        )
        .filter(lambda item: item[1] is not None)
    )

    # After join: (zip_code, ((total_population, total_housing), income_float))
    result_rdd = (
        population_rdd.join(income_rdd)
        .map(
            lambda item: (
                item[0],                                    # zip_code
                item[1][0][0],                              # total_population
                round(
                    item[1][1] * item[1][0][1] / item[1][0][0], 6
                ) if item[1][0][0] else 0.0,               # income * housing / population
            )
        )
        .sortBy(lambda item: item[0])
    )

    result = result_rdd.collect()
    elapsed = perf_counter() - start

    print(f"Elapsed: {elapsed:.4f}s")
    for zip_code, total_population, per_capita in result:
        print(
            f"zip_code={zip_code}, total_population={total_population}, "
            f"per_capita={per_capita}"
        )

    if output_path:
        if "://" in output_path:
            sc.parallelize(result, 1).saveAsTextFile(output_path)
        else:
            write_local_text_output(output_path, result)
        print(f"Saved output to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
