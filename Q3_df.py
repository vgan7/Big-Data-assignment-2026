from __future__ import annotations

import argparse
import os
import statistics
import sys
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    explode_outer,
    regexp_replace,
    round as round_,
    sum as sum_,
)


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


# All join strategies to benchmark; None means let Catalyst decide on its own.
JOIN_STRATEGIES = [
    None,
    "MERGE",
    "SHUFFLE_HASH",
    "SHUFFLE_REPLICATE_NL",
    "BROADCAST",  
]


def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run Query 3 on Census + income data using the DataFrame API."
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


def run_strategy(population_df, income_df, hint):
    label = hint if hint else "NO HINT"
    print(f"\n{'='*60}")
    print(f"Strategy: {label}")
    print(f"{'='*60}")

    # Apply the hint to the smaller income side when a strategy is requested.
    income = income_df.hint(hint) if hint else income_df

    # Table aliases make the zip_code column unambiguous after the join.
    joined_df = population_df.alias("pop").join(
        income.alias("inc"),
        col("pop.zip_code") == col("inc.zip_code"),
        "inner",
    )
    joined_df.explain("formatted")

    result_df = (
        joined_df
        .select(
            col("pop.zip_code").alias("zip_code"),
            col("pop.total_population"),
            round_(
                col("inc.estimated_median_income") * col("pop.total_housing") / col("pop.total_population"),
                6,
            ).alias("per_capita"),
        )
        .orderBy(col("zip_code").asc())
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

    builder = SparkSession.builder.appName("Q3 DataFrame execution")
    # Local files imply local mode; remote URIs let spark-submit decide the cluster settings.
    if args.master:
        builder = builder.master(args.master)
        if args.master.startswith("local"):
            builder = builder.config("spark.submit.deployMode", "client")
    elif "://" not in args.geojson:
        builder = builder.master("local[*]").config("spark.submit.deployMode", "client")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    output_path = args.output
    if output_path is None and args.base_path:
        output_path = build_path(
            args.base_path, f"Q3_df_{spark.sparkContext.applicationId}"
        )

    print(f"GeoJSON path: {args.geojson}")
    print(f"Income path: {args.income}")

    # ── Part 1: cold run for RDD comparison ─────────────────────────────────
    # No cache, single collect, NO HINT — mirrors what Q3_rdd.py measures.
    global_start = perf_counter()

    pop_cold = (
        spark.read.option("multiline", "true")
        .json(args.geojson)
        .select(explode_outer("features").alias("feature"))
        .select(
            col("feature.properties.ZCTA20").alias("zip_code"),
            col("feature.properties.POP20").cast("long").alias("population"),
            col("feature.properties.HOUSING20").cast("long").alias("housing"),
        )
        .groupBy("zip_code")
        .agg(
            sum_("population").alias("total_population"),
            sum_("housing").alias("total_housing"),
        )
        .filter(col("total_population").isNotNull())
    )

    inc_cold = (
        spark.read.parquet(args.income)
        .select(
            col("Zip Code").alias("zip_code"),
            regexp_replace(col("Estimated Median Income"), r"[$,]", "")
            .cast("double")
            .alias("estimated_median_income"),
        )
        .filter(col("zip_code").isNotNull())
    )

    (
        pop_cold.alias("pop").join(
            inc_cold.alias("inc"),
            col("pop.zip_code") == col("inc.zip_code"),
            "inner",
        )
        .select(
            col("pop.zip_code").alias("zip_code"),
            col("pop.total_population"),
            round_(
                col("inc.estimated_median_income") * col("pop.total_housing") / col("pop.total_population"),
                6,
            ).alias("per_capita"),
        )
        .orderBy(col("zip_code").asc())
        .collect()
    )

    print(f"Total elapsed: {perf_counter() - global_start:.4f}s")

    # ── Part 2: strategy benchmark with cache ────────────────────────────────
    geo_df = (
        spark.read.option("multiline", "true")
        .json(args.geojson)
        .select(explode_outer("features").alias("feature"))
        .select(
            col("feature.properties.ZCTA20").alias("zip_code"),
            col("feature.properties.POP20").cast("long").alias("population"),
            col("feature.properties.HOUSING20").cast("long").alias("housing"),
        )
    )

    # Sum population across all census blocks that share the same zip code.
    population_df = (
        geo_df.groupBy("zip_code")
        .agg(
            sum_("population").alias("total_population"),
            sum_("housing").alias("total_housing"),
        )
        .filter(col("total_population").isNotNull())
        .cache()
    )

    # Income values are stored as "$52,806" — strip the dollar sign and thousands
    # comma before casting, otherwise every row silently becomes NULL.
    income_df = (
        spark.read.parquet(args.income)
        .select(
            col("Zip Code").alias("zip_code"),
            regexp_replace(col("Estimated Median Income"), r"[$,]", "")
            .cast("double")
            .alias("estimated_median_income"),
        )
        .filter(col("zip_code").isNotNull())
        .cache()
    )

    # Materialise both caches before the strategy loop so loading time is not counted.
    pop_count = population_df.count()
    inc_count = income_df.count()
    print(f"\nPopulation zip codes: {pop_count}")
    print(f"Income zip codes: {inc_count}")

    final_result = None
    final_df = None

    for hint in JOIN_STRATEGIES:
        final_result, final_df = run_strategy(population_df, income_df, hint)

    # Print the result table once — the values are the same across all strategies.
    print(f"\n{'='*60}")
    print("Result (sorted by zip code):")
    print(f"{'='*60}")
    for row in final_result:
        print(
            f"zip_code={row.zip_code}, total_population={row.total_population}, "
            f"per_capita={row.per_capita}"
        )

    if output_path:
        if "://" in output_path:
            # coalesce(1) keeps the output as a single file, easier to inspect after a lab run.
            final_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path)
        else:
            final_df.write.mode("overwrite").option("header", "true").csv(output_path)
        print(f"\nSaved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
