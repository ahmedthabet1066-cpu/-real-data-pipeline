import os
import sys
from decimal import Decimal

# Keep the Spark driver and Python workers on the same interpreter.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, IntegerType, StructField, StructType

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
