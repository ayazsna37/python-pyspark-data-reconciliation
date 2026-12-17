import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

start_time = time.time()

spark = (
    SparkSession.builder
    .appName("PySpark_Data_Reconciliation_Tool")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

PK_COL = "order_id"
COMPARE_COLS = ["customer_id", "city", "status", "amount"]

src_df = spark.read.csv("data/source_orders.csv", header=True, inferSchema=True)
tgt_df = spark.read.csv("data/target_orders.csv", header=True, inferSchema=True)

# ==================== TODO 1 ====================
src_count = src_df.count()
tgt_count = tgt_df.count()
src_dup_keys = src_df.groupBy(PK_COL).count().filter(F.col("count") > 1).count()
tgt_dup_keys = tgt_df.groupBy(PK_COL).count().filter(F.col("count") > 1).count()

# ==================== TODO 2 ====================
def add_row_hash(df, cols):
    hash_expr = F.md5(
        F.concat_ws(
            "||",
            *[F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in cols]
        )
    )
    return df.withColumn("row_hash", hash_expr)

src_hashed = add_row_hash(src_df, COMPARE_COLS)
tgt_hashed = add_row_hash(tgt_df, COMPARE_COLS)

# ==================== TODO 3 ====================
missing_df = src_hashed.join(tgt_hashed, on=PK_COL, how="left_anti")
extra_df = tgt_hashed.join(src_hashed, on=PK_COL, how="left_anti")
mismatch_df = (
    src_hashed.alias("s")
    .join(tgt_hashed.alias("t"), on=PK_COL, how="inner")
    .filter(F.col("s.row_hash") != F.col("t.row_hash"))
)

# ==================== TODO 4 ====================
missing_count = missing_df.count()
extra_count = extra_df.count()
mismatch_count = mismatch_df.count()
exact_match_count = src_count - missing_count - mismatch_count

elapsed = round(time.time() - start_time, 2)
print("=== PYSPARK LARGE-DATASET RECONCILIATION SUMMARY ===")
print(f"Source Row Count          : {src_count:,}")
print(f"Target Row Count          : {tgt_count:,}")
print(f"Source Duplicate Keys     : {src_dup_keys}")
print(f"Target Duplicate Keys     : {tgt_dup_keys}")
print(f"Exact Matches             : {exact_match_count:,}")
print(f"MISSING_IN_TARGET         : {missing_count}")
print(f"EXTRA_IN_TARGET           : {extra_count}")
print(f"VALUE_MISMATCH            : {mismatch_count}")
print(f"Execution Time            : {elapsed} sec")

# ==================== TODO 5: STANDARDIZE DISCREPANCY DATAFRAMES ====================
os.makedirs("output", exist_ok=True)

def format_all_cols(cols, prefix=""):
    col_prefix = f"{prefix}." if prefix else ""
    return F.concat_ws(
        " | ",
        *[
            F.concat(F.lit(f"{c}="), F.coalesce(F.col(f"{col_prefix}{c}").cast("string"), F.lit("NULL")))
            for c in cols
        ]
    )

# 1. MISSING_IN_TARGET
missing_report_df = missing_df.select(
    F.col(PK_COL),
    F.lit("MISSING_IN_TARGET").alias("discrepancy_type"),
    F.lit("ALL_COLUMNS").alias("mismatched_columns"),
    format_all_cols(COMPARE_COLS).alias("source_values"),
    F.lit("MISSING").alias("target_values"),
)

# 2. EXTRA_IN_TARGET
extra_report_df = extra_df.select(
    F.col(PK_COL),
    F.lit("EXTRA_IN_TARGET").alias("discrepancy_type"),
    F.lit("ALL_COLUMNS").alias("mismatched_columns"),
    F.lit("MISSING").alias("source_values"),
    format_all_cols(COMPARE_COLS).alias("target_values"),
)

# 3. VALUE_MISMATCH
mismatch_report_df = mismatch_df.select(
    F.col(PK_COL),
    F.lit("VALUE_MISMATCH").alias("discrepancy_type"),
    F.concat_ws(", ", *[
        F.when(~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}")), F.lit(c)) for c in COMPARE_COLS
    ]).alias("mismatched_columns"),
    F.concat_ws(" | ", *[
        F.when(~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}")),
               F.concat(F.lit(f"{c}="), F.coalesce(F.col(f"s.{c}").cast("string"), F.lit("NULL"))))
        for c in COMPARE_COLS
    ]).alias("source_values"),
    F.concat_ws(" | ", *[
        F.when(~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}")),
               F.concat(F.lit(f"{c}="), F.coalesce(F.col(f"t.{c}").cast("string"), F.lit("NULL"))))
        for c in COMPARE_COLS
    ]).alias("target_values"),
)

# ==================== TODO 6: UNION & EXPORT SINGLE CSV REPORT ====================
final_report_df = (
    missing_report_df
    .unionByName(extra_report_df)
    .unionByName(mismatch_report_df)
    .orderBy("discrepancy_type", PK_COL)
)

final_pd = final_report_df.toPandas()
final_pd.to_csv("output/pyspark_mismatch_report.csv", index=False)
print(f"\nSaved {len(final_pd)} discrepancies to output/pyspark_mismatch_report.csv")
final_report_df.show(10, truncate=False)

spark.stop()