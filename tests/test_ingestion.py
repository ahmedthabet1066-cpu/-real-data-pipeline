import os
import sys
from datetime import date
from decimal import Decimal

# Keep the Spark driver and Python workers on the same interpreter.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from src.data_quality import validate_sales_data
from src.ingestion import split_valid_records


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("SalesPipelineTests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_split_valid_records_handles_null_zero_and_negative_values(spark):
    schema = StructType(
        [
            StructField("order_id", IntegerType(), nullable=False),
            StructField("price", DecimalType(10, 2), nullable=True),
            StructField("quantity", IntegerType(), nullable=True),
        ]
    )
    rows = [
        (1, Decimal("10.00"), 2),
        (2, Decimal("25.00"), 1),
        (3, None, 1),
        (4, Decimal("0.00"), 1),
        (5, Decimal("-5.00"), 1),
        (6, Decimal("15.00"), None),
        (7, Decimal("15.00"), 0),
        (8, Decimal("15.00"), -2),
    ]
    source_df = spark.createDataFrame(rows, schema=schema)

    clean_df, invalid_df = split_valid_records(source_df)

    clean_ids = {
        row["order_id"] for row in clean_df.select("order_id").collect()
    }
    invalid_ids = {
        row["order_id"] for row in invalid_df.select("order_id").collect()
    }

    assert clean_ids == {1, 2}
    assert invalid_ids == {3, 4, 5, 6, 7, 8}
    assert clean_df.count() + invalid_df.count() == source_df.count()


def test_split_valid_records_handles_empty_clean_output(spark):
    schema = StructType(
        [
            StructField("order_id", IntegerType(), nullable=False),
            StructField("price", DecimalType(10, 2), nullable=True),
            StructField("quantity", IntegerType(), nullable=True),
        ]
    )
    rows = [
        (1, None, 1),
        (2, Decimal("10.00"), 0),
    ]
    source_df = spark.createDataFrame(rows, schema=schema)

    clean_df, invalid_df = split_valid_records(source_df)

    assert clean_df.count() == 0
    assert invalid_df.count() == 2


def test_validate_sales_data_reports_quality_metrics(spark):
    schema = StructType(
        [
            StructField("order_id", IntegerType(), nullable=True),
            StructField("customer", StringType(), nullable=True),
            StructField("product", StringType(), nullable=True),
            StructField("category", StringType(), nullable=True),
            StructField("price", DecimalType(10, 2), nullable=True),
            StructField("quantity", IntegerType(), nullable=True),
            StructField("order_date", DateType(), nullable=True),
        ]
    )
    rows = [
        (1, "Ahmed", "Laptop", "Electronics", Decimal("10.00"), 2, date(2026, 12, 1)),
        (2, "Mona", "Mouse", "Electronics", Decimal("0.00"), 1, date(2026, 12, 2)),
        (2, None, "Keyboard", "Electronics", Decimal("20.00"), -1, date(2026, 12, 3)),
        (3, "Omar", "Desk", "Furniture", Decimal("30.00"), 1, date(2026, 12, 4)),
    ]
    source_df = spark.createDataFrame(rows, schema=schema)

    metrics = validate_sales_data(source_df)

    assert metrics == {
        "total_rows": 4,
        "rows_with_nulls": 1,
        "invalid_prices": 1,
        "invalid_quantities": 1,
        "duplicate_order_ids": 1,
    }


def test_validate_sales_data_rejects_missing_required_columns(spark):
    source_df = spark.createDataFrame([(1,)], ["order_id"])

    with pytest.raises(ValueError, match="Missing columns"):
        validate_sales_data(source_df)
