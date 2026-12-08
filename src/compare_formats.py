import os
import sys
from collections import Counter
from pathlib import Path
from statistics import median
from time import perf_counter

# Use one Python version for the Spark driver and Python workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    csv_path = project_root / "data" / "raw" / "sales.csv"
    parquet_path = project_root / "data" / "processed" / "clean"

    if not csv_path.is_file():
        raise FileNotFoundError(f"Input CSV was not found: {csv_path}")
    if not parquet_path.is_dir():
        raise FileNotFoundError(
            f"Clean Parquet output was not found: {parquet_path}. "
            "Run run_pipeline.ps1 first."
        )

    spark = (
        SparkSession.builder
        .appName("CompareCSVAndParquet")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        schema = spark.read.parquet(str(parquet_path)).schema

        def make_query(format_name: str):
            if format_name == "CSV":
                source_df = (
                    spark.read
                    .option("header", True)
                    .schema(schema)
                    .csv(str(csv_path))
                )
            elif format_name == "Parquet":
                source_df = spark.read.parquet(str(parquet_path))
            else:
                raise ValueError(f"Unsupported format: {format_name}")

            return (
                source_df
                .filter(
                    col("price").isNotNull()
                    & (col("price") > 0)
                    & col("quantity").isNotNull()
                    & (col("quantity") > 0)
                )
                .select("price", "quantity")
                .filter(col("price") > 1000)
            )

        csv_query = make_query("CSV")
        parquet_query = make_query("Parquet")

        print("\n=== CSV execution plan ===")
        csv_query.explain("formatted")
        print("\n=== PARQUET execution plan ===")
        parquet_query.explain("formatted")

        csv_rows = csv_query.collect()
        parquet_rows = parquet_query.collect()
        csv_result = Counter(
            (row["price"], row["quantity"]) for row in csv_rows
        )
        parquet_result = Counter(
            (row["price"], row["quantity"]) for row in parquet_rows
        )

        print("\n=== Correctness check ===")
        print("CSV rows:", sum(csv_result.values()))
        print("Parquet rows:", sum(parquet_result.values()))
        results_match = csv_result == parquet_result
        print("Same result:", results_match)
        if not results_match:
            raise RuntimeError(
                "CSV and Parquet queries returned different results; "
                "the format benchmark is not valid."
            )

        csv_times = []
        parquet_times = []
        for trial in range(5):
            ordered_queries = (
                ((csv_query, csv_times), (parquet_query, parquet_times))
                if trial % 2 == 0
                else ((parquet_query, parquet_times), (csv_query, csv_times))
            )
            for query, timings in ordered_queries:
                start = perf_counter()
                query.collect()
                timings.append(perf_counter() - start)

        csv_bytes = csv_path.stat().st_size
        parquet_files = list(parquet_path.glob("part-*.parquet"))
        parquet_bytes = sum(file.stat().st_size for file in parquet_files)

        print("\n=== File sizes ===")
        print(f"CSV: {csv_bytes:,} bytes")
        print(f"Parquet data files: {parquet_bytes:,} bytes")
        if csv_bytes:
            print(f"Parquet / CSV size: {parquet_bytes / csv_bytes:.2%}")

        print("\n=== Read timings (5 trials, after warm-up) ===")
        print(f"CSV median: {median(csv_times):.6f} seconds")
        print(f"Parquet median: {median(parquet_times):.6f} seconds")
        print(
            "Note: the 10-row sample is too small for a reliable "
            "performance conclusion."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
