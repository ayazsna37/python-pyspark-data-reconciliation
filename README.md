# Python & PySpark Data Reconciliation Tool

An automated ETL QA reconciliation suite built with **Python (pandas)**, **PySpark**, and **PostgreSQL** that compares source and target datasets across row counts, primary keys, and column-level values, outputting standardized CSV discrepancy reports.

## Key Capabilities
* **PostgreSQL + pandas Reconciler (`src/pandas_pg_recon.py`)**: Connects to PostgreSQL via environment variables (`PG_PASSWORD`), flags duplicate target keys prior to merging, and reconciles `retail_src.raw_sales` against `retail_dw.fact_sales`.
* **PySpark Large-Dataset Reconciler (`src/pyspark_recon.py`)**: Reconciles 50,000-row datasets using distributed PySpark DataFrames, `left_anti` joins, null-safe MD5 row hashing (`F.coalesce(..., "__NULL__")` + `F.concat_ws`), and `eqNullSafe()` column-level diffing.
* **Standardized CSV Mismatch Reports (`output/`)**: Categorizes every defect into `MISSING_IN_TARGET`, `EXTRA_IN_TARGET`, `VALUE_MISMATCH`, or `DUPLICATE_KEY` with exact `source_values` vs. `target_values`.

## Sample Validation Results

### 1. PySpark 50,000-Row Reconciliation (`output/pyspark_mismatch_report.csv`)
| Metric | Result |
| :--- | :--- |
| Source Row Count | 50,000 |
| Target Row Count | 49,996 |
| Exact Matches (incl. matched NULLs) | 49,968 |
| `MISSING_IN_TARGET` | 12 |
| `EXTRA_IN_TARGET` | 8 |
| `VALUE_MISMATCH` | 20 |

### 2. Sample CSV Output
```csv
order_id,discrepancy_type,mismatched_columns,source_values,target_values
ORD-050001,EXTRA_IN_TARGET,ALL_COLUMNS,MISSING,customer_id=CUST-9001 | city=Surat | status=Completed | amount=130.0
ORD-000041,MISSING_IN_TARGET,ALL_COLUMNS,customer_id=CUST-0042 | city=Delhi | status=Processing | amount=101.25,MISSING
ORD-000021,VALUE_MISMATCH,status,status=Completed,status=Cancelled
ORD-000029,VALUE_MISMATCH,city,city=Pune,city=NULL
```

## How to Run Locally

1. Create a virtual environment and install dependencies:
```bash
python -m venv venv
source venv/Scripts/activate   # Windows Git Bash
pip install -r requirements.txt
```

2. Generate the 50,000-row synthetic datasets and run the PySpark reconciler:
```bash
python src/generate_datasets.py
python src/pyspark_recon.py
```

3. *(Optional)* To run the PostgreSQL reconciler against your local `etl_qa_bootcamp` database:
```bash
export PG_PASSWORD="your_postgres_password"
python src/pandas_pg_recon.py
```