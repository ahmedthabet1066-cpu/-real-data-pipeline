import os
import sys
from pathlib import Path

# Pin Spark's Python workers to the same interpreter running this script.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, sum as spark_sum
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def split_valid_records(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split records using the pipeline's price and quantity quality rules."""
    valid_condition = (
        col("price").isNotNull()
        & (col("price") > 0)
        & col("quantity").isNotNull()
        & (col("quantity") > 0)
    )

    clean_df = df.filter(valid_condition)
    invalid_df = df.filter(~valid_condition)
    return clean_df, invalid_df


def main() -> None:
    """Read sales data, validate records, and write clean/invalid Parquet outputs."""
    project_root = Path(__file__).resolve().parents[1]
    input_path = project_root / "data" / "raw" / "sales.csv"
    clean_output_path = project_root / "data" / "processed" / "clean"
    invalid_output_path = project_root / "data" / "processed" / "invalid"

    if not input_path.is_file():
        raise FileNotFoundError(f"Input CSV was not found: {input_path}")

    spark = (
        SparkSession.builder
        .appName("SalesPipeline")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        schema = StructType(
            [
                StructField("order_id", IntegerType(), True),
                StructField("customer", StringType(), True),
                StructField("product", StringType(), True),
                StructField("category", StringType(), True),
                StructField("price", DecimalType(10, 2), True),
                StructField("quantity", IntegerType(), True),
                StructField("order_date", DateType(), True),
            ]
        )

        df = (
            spark.read
            .option("header", True)
            .schema(schema)
            .csv(str(input_path))
        )

        print("\n=== Source schema ===")
        df.printSchema()
        print("\n=== Source sample ===")
        df.show(truncate=False)

        print("\n=== NULL counts by column ===")
        null_counts = df.select(
            [
                spark_sum(col(column_name).isNull().cast("int")).alias(
                    column_name
                )
                for column_name in df.columns
            ]
        )
        null_counts.show()

        print("\n=== Invalid prices (zero or negative) ===")
        df.filter(col("price") <= 0).show(truncate=False)
        print("\n=== Invalid quantities (zero or negative) ===")
        df.filter(col("quantity") <= 0).show(truncate=False)

        print("\n=== Duplicate order IDs (diagnostic only) ===")
        (
            df.groupBy("order_id")
            .count()
            .filter(col("count") > 1)
            .show(truncate=False)
        )

        # Duplicate IDs are reported, not removed: the correct deduplication
        # rule depends on the business meaning of order_id.
        clean_df, invalid_df = split_valid_records(df)

        total_count = df.count()
        clean_count = clean_df.count()
        invalid_count = invalid_df.count()

        print("\n=== Data quality reconciliation ===")
        print(f"Total records: {total_count}")
        print(f"Clean records: {clean_count}")
        print(f"Invalid records: {invalid_count}")

        all_records_accounted_for = clean_count + invalid_count == total_count
        print(f"All records accounted for: {all_records_accounted_for}")
        if not all_records_accounted_for:
            raise RuntimeError(
                "Data quality reconciliation failed: records are missing "
                "from the clean/invalid split."
            )

        clean_output_path.parent.mkdir(parents=True, exist_ok=True)
        print("\n=== Writing Parquet outputs ===")
        clean_df.write.mode("overwrite").parquet(str(clean_output_path))
        invalid_df.write.mode("overwrite").parquet(str(invalid_output_path))

        print(f"Clean output: {clean_output_path}")
        print(f"Invalid output: {invalid_output_path}")
        print("Pipeline completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
