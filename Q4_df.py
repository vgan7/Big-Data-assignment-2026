from __future__ import annotations

import argparse
import os
import statistics
import sys
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    cos,
    lit,
    monotonically_increasing_id,
    pow as pow_,
    radians,
    asin,
    row_number,
    round as round_,
    sin,
    sqrt,
)
from pyspark.sql.window import Window


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


DEFAULT_CRIME_2010 = "data/LA_Crime_Data_2010_2019.parquet"
DEFAULT_CRIME_2020 = "data/LA_Crime_Data_2020_2025.parquet"
DEFAULT_POLICE = "data/LA_Police_Stations.parquet"


JOIN_STRATEGIES = [
    None,
    "BROADCAST",
    "MERGE",
    "SHUFFLE_HASH",
    "SHUFFLE_REPLICATE_NL",
]


def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def load_dataset(spark: SparkSession, path: str):
    if path.lower().endswith(".parquet"):
        return spark.read.parquet(path)
    
    return spark.read.option("header", True).option("inferSchema", True).csv(path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Query 4: for each police division compute the number of crimes "
            "closest to it and the average distance. Runs all join strategies "
            "in sequence and prints per-strategy timings."
        )
    )
    parser.add_argument(
        "--base-path",
        help="Base path that contains data/ and the default output location.",
    )
    parser.add_argument("--master", help="Optional Spark master.")
    parser.add_argument("--output", help="Explicit output path for the result CSV.")
    parser.add_argument("--crime-2010", help="Explicit path to the 2010-2019 crime dataset.")
    parser.add_argument("--crime-2020", help="Explicit path to the 2020-2025 crime dataset.")
    parser.add_argument("--police", help="Explicit path to the police stations dataset.")
    return parser.parse_args()


def haversine_km(lat1, lon1, lat2, lon2):
    # Standard haversine formula; Earth radius 6371 km.
    dlat = radians(lat1 - lat2) / 2
    dlon = radians(lon1 - lon2) / 2
    a = pow_(sin(dlat), 2) + cos(radians(lat1)) * cos(radians(lat2)) * pow_(sin(dlon), 2)
    return 2 * 6371 * asin(sqrt(a))


def run_strategy(spark, crime_df, police_df, hint, app_id):
    label = hint if hint else "NO HINT"
    print(f"\n{'='*60}")
    print(f"Strategy: {label}")
    print(f"{'='*60}")

    # Apply the hint to the smaller police stations side when a strategy is requested.
    stations = police_df.hint(hint) if hint else police_df

    
    joined_df = crime_df.join(stations, "join_key")
    joined_df.explain("formatted")

    # rank() over each crime picks the nearest station; only rank 1 is kept.
    window_spec = Window.partitionBy("crime_id").orderBy(col("distance_km").asc())

    result_df = (
        joined_df.withColumn(
            "distance_km",
            haversine_km(col("lat"), col("lon"), col("station_lat"), col("station_lon")),
        )
        .withColumn("rank", row_number().over(window_spec))
        .filter(col("rank") == 1)
        .groupBy("division")
        .agg(
            round_(avg("distance_km"), 3).alias("average_distance"),
            count("*").alias("count"),
        )
        .orderBy(col("count").desc(), col("division").asc())
    )

    times = []
    first_result = None
    for i in range(3):
        start = perf_counter()
        result = result_df.collect()
        elapsed = perf_counter() - start
        times.append(elapsed)
        print(f"  Repetition {i + 1}: {elapsed:.2f}s")
        if first_result is None:
            first_result = result

    median_time = statistics.median(times)
    print(f"Strategy: {label} — Median execution time: {median_time:.2f}s")
    return first_result, result_df


def main() -> None:
    args = parse_args()

    crime_path_2010 = args.crime_2010 or (
        build_path(args.base_path, DEFAULT_CRIME_2010) if args.base_path else DEFAULT_CRIME_2010
    )
    crime_path_2020 = args.crime_2020 or (
        build_path(args.base_path, DEFAULT_CRIME_2020) if args.base_path else DEFAULT_CRIME_2020
    )
    police_path = args.police or (
        build_path(args.base_path, DEFAULT_POLICE) if args.base_path else DEFAULT_POLICE
    )

    builder = SparkSession.builder.appName("Q4 DataFrame execution")
    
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
            args.base_path, f"Q4_df_{spark.sparkContext.applicationId}"
        )

    print(f"Crime 2010-2019 path: {crime_path_2010}")
    print(f"Crime 2020-2025 path: {crime_path_2020}")
    print(f"Police stations path: {police_path}")

    crime_raw = load_dataset(spark, crime_path_2010).unionByName(
    load_dataset(spark, crime_path_2020), allowMissingColumns=True)  

    
    crime_df = (
        crime_raw.select(
            col("LAT").cast("double").alias("lat"),
            col("LON").cast("double").alias("lon"),
        )
        .filter(
            col("lat").isNotNull()
            & col("lon").isNotNull()
            & (col("lat") != 0.0)
            & (col("lon") != 0.0)
        )
        # A unique id per crime is needed to find the nearest station.
        .withColumn("crime_id", monotonically_increasing_id())
        .withColumn("join_key", lit(1))
        .cache()
    )

    # Known schema: X = longitude, Y = latitude, DIVISION = division name.
    police_df = (
        load_dataset(spark, police_path)
        .select(
            col("DIVISION").cast("string").alias("division"),
            col("Y").cast("double").alias("station_lat"),
            col("X").cast("double").alias("station_lon"),
        )
        .filter(col("division").isNotNull())
        .withColumn("join_key", lit(1))
        .cache()
    )

    # Materialise both caches before the strategy loop so loading time is not included.
    crime_count = crime_df.count()
    station_count = police_df.count()
    print(f"\nCrime records: {crime_count:,}")
    print(f"Police stations: {station_count}")

    final_result = None
    final_df = None

    for hint in JOIN_STRATEGIES:
        final_result, final_df = run_strategy(
            spark, crime_df, police_df, hint, spark.sparkContext.applicationId
        )

    
    print(f"\n{'='*60}")
    print("Result (sorted by crime count descending):")
    print(f"{'='*60}")
    print(f"{'division':<22} {'average_distance':>16} {'#':>10}")
    print("-" * 52)
    for row in final_result:
        print(f"{row.division:<22} {row.average_distance:>16.3f} {row['count']:>10}")

    if output_path:
        if "://" in output_path:
            
            final_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path)
        else:
            final_df.write.mode("overwrite").option("header", "true").csv(output_path)
        print(f"\nSaved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
