from pyspark.sql import DataFrame
from pyspark.sql import functions as F


REQUIRED_COLUMNS = [
    "order_id",
    "customer",
    "product",
    "category",
    "price",
    "quantity",
    "order_date",
]


def validate_sales_data(df: DataFrame) -> dict:
    missing = [
        column for column in REQUIRED_COLUMNS
        if column not in df.columns
    ]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    null_condition = F.col(REQUIRED_COLUMNS[0]).isNull()

    for column in REQUIRED_COLUMNS[1:]:
        null_condition = null_condition | F.col(column).isNull()

    return {
        "total_rows": df.count(),
        "rows_with_nulls": df.filter(null_condition).count(),
        "invalid_prices": df.filter(
            F.col("price").isNull() | (F.col("price") <= 0)
        ).count(),
        "invalid_quantities": df.filter(
            F.col("quantity").isNull() | (F.col("quantity") <= 0)
        ).count(),
        "duplicate_order_ids": (
            df.groupBy("order_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        ),
    }