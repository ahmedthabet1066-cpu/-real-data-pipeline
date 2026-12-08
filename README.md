# Sales Data Pipeline (PySpark)

A local batch data-engineering project that ingests sales data from CSV, applies data-quality rules with Apache Spark, and writes clean and invalid records to Parquet.

## What the pipeline does

1. Reads `data/raw/sales.csv` using an explicit Spark schema.
2. Profiles NULL values across all input columns.
3. Reports non-positive prices and quantities.
4. Reports duplicate `order_id` values for investigation. It does not automatically delete duplicates because the correct rule depends on the business meaning of an order.
5. Splits records into clean and invalid datasets. A record is considered clean when `price` and `quantity` are both non-NULL and greater than zero.
6. Reconciles record counts and fails if any input record is missing from the two outputs.
7. Writes the results as Parquet.

## Project structure

```text
real-data-pipeline/
├── data/
│   ├── raw/sales.csv
│   └── processed/
│       ├── clean/
│       └── invalid/
├── sql/
├── src/
│   ├── ingestion.py
│   └── compare_formats.py
├── tests/
│   └── test_ingestion.py
├── .gitignore
├── requirements.txt
├── run_pipeline.ps1
└── README.md
```

The `data/` directory is intentionally excluded from Git so local input and generated data files are not committed.

## Requirements

- Windows 10/11 for the supplied PowerShell runner.
- Python 3.11 (tested locally with Python 3.11.9).
- Java 17 or newer (the current local Windows setup uses Java 17 for its Hadoop runtime).
- Apache PySpark 4.2.0.
- A Hadoop Windows runtime only when required by the local Windows Spark setup.

## Setup

From the project root, create and activate a virtual environment:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

The PowerShell runner looks for the optional local runtime under:

- `%USERPROFILE%\hadoop-runtime\jdk-17.0.21.1+2-jre`
- `%USERPROFILE%\hadoop-runtime\hadoop-3.5.0`

Existing `JAVA_HOME` and `HADOOP_HOME` variables take precedence. On another computer, configure these variables for that computer's Java/Hadoop installation before running the pipeline.

## Input data

Place the source CSV at `data/raw/sales.csv`.

Expected columns:

| Column | Expected type |
|---|---|
| order_id | Integer |
| customer | String |
| product | String |
| category | String |
| price | Decimal(10,2) |
| quantity | Integer |
| order_date | Date (`yyyy-MM-dd`) |

## Run the pipeline

From the project root in PowerShell:

```powershell
.\run_pipeline.ps1
```

Outputs are written to:

- `data/processed/clean/`
- `data/processed/invalid/`

Both outputs use Parquet format.

## Run tests

```powershell
python -m pytest -q
```

Tests cover the clean/invalid split, including NULL, zero, and negative values for price and quantity.

## Compare CSV and Parquet

Run the ingestion pipeline first so the clean Parquet output exists. Then run:

```powershell
python .\src\compare_formats.py
```

The comparison applies equivalent query conditions to both sources, checks that results match, prints execution plans, reports file sizes, and measures median read times after a warm-up.

**Performance note:** the included sample has only 10 rows. Its timings are for learning and workflow validation, not for claiming that one format is faster in production.

## Current local validation

The pipeline has been run successfully against the current local 10-row sample:

- Total records: 10
- Clean records: 10
- Invalid records: 0
- All records accounted for: True

These values describe the current sample file; they are not hard-coded expectations for future input data.
