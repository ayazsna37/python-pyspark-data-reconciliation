import os
import warnings
import pandas as pd
import psycopg2

warnings.filterwarnings("ignore", category=UserWarning)

pg_password = os.getenv("PG_PASSWORD")
if not pg_password:
    raise ValueError("PG_PASSWORD environment variable is not set. Run: export PG_PASSWORD='your_password'")

conn = psycopg2.connect(
    host="localhost",
    port="5432",
    database="etl_qa_database",
    user="postgres",
    password=pg_password
)

src_query = """
SELECT
    order_id,
    quantity,
    ROUND(quantity * unit_price * (1 - discount_pct / 100.0), 2) AS net_amount
FROM retail_src.raw_sales
WHERE order_status = 'Completed';
"""
tgt_query = """
SELECT
    order_id,
    quantity,
    net_amount
FROM retail_dw.fact_sales;
"""

src_df = pd.read_sql(src_query, conn)
tgt_df = pd.read_sql(tgt_query, conn)
conn.close()

src_df["net_amount"] = src_df["net_amount"].astype(float)
tgt_df["net_amount"] = tgt_df["net_amount"].astype(float)

# ==================== TODO 1 ====================
dup_tgt_df = tgt_df[tgt_df.duplicated(subset=["order_id"], keep=False)]
tgt_dedup = tgt_df.drop_duplicates(subset=["order_id"], keep="first")

# ==================== TODO 2 ====================
merged_df = pd.merge(
    src_df,
    tgt_dedup,
    on="order_id",
    how="outer",
    suffixes=("_src", "_tgt"),
    indicator=True
)

# ==================== TODO 3 ====================
missing_df = merged_df[merged_df["_merge"] == "left_only"]
extra_df = merged_df[merged_df["_merge"] == "right_only"]
mismatch_df = merged_df[
    (merged_df["_merge"] == "both") &
    (
        (merged_df["net_amount_src"] != merged_df["net_amount_tgt"]) |
        (merged_df["quantity_src"] != merged_df["quantity_tgt"])
    )
]

print("=== POSTGRESQL + PANDAS RECONCILIATION SUMMARY ===")
print(f"Source Rows (Completed)   : {len(src_df)}")
print(f"Target Rows (Raw)         : {len(tgt_df)}")
print(f"Duplicate Keys in Target  : {dup_tgt_df['order_id'].nunique()} ({len(dup_tgt_df)} rows)")
print(f"MISSING_IN_TARGET         : {len(missing_df)}")
print(f"EXTRA_IN_TARGET           : {len(extra_df)}")
print(f"VALUE_MISMATCH            : {len(mismatch_df)}")

# ==================== TODO 4: BUILD & EXPORT CSV REPORT ====================
os.makedirs("output", exist_ok=True)
report_rows = []

# 1. Duplicate Keys in Target
for oid, grp in dup_tgt_df.groupby("order_id"):
    report_rows.append({
        "order_id": oid,
        "discrepancy_type": "DUPLICATE_KEY",
        "mismatched_columns": "order_id",
        "source_values": "row_count=1",
        "target_values": f"row_count={len(grp)}"
    })

# 2. Missing in Target
for _, row in missing_df.iterrows():
    report_rows.append({
        "order_id": row["order_id"],
        "discrepancy_type": "MISSING_IN_TARGET",
        "mismatched_columns": "ALL_COLUMNS",
        "source_values": f"quantity={int(row['quantity_src'])} | net_amount={row['net_amount_src']}",
        "target_values": "MISSING"
    })

# 3. Extra in Target
for _, row in extra_df.iterrows():
    report_rows.append({
        "order_id": row["order_id"],
        "discrepancy_type": "EXTRA_IN_TARGET",
        "mismatched_columns": "ALL_COLUMNS",
        "source_values": "MISSING",
        "target_values": f"quantity={int(row['quantity_tgt'])} | net_amount={row['net_amount_tgt']}"
    })

# 4. Value Mismatches
for _, row in mismatch_df.iterrows():
    diff_cols = []
    src_parts = []
    tgt_parts = []
    if row["quantity_src"] != row["quantity_tgt"]:
        diff_cols.append("quantity")
        src_parts.append(f"quantity={int(row['quantity_src'])}")
        tgt_parts.append(f"quantity={int(row['quantity_tgt'])}")
    if round(float(row["net_amount_src"]), 2) != round(float(row["net_amount_tgt"]), 2):
        diff_cols.append("net_amount")
        src_parts.append(f"net_amount={row['net_amount_src']}")
        tgt_parts.append(f"net_amount={row['net_amount_tgt']}")
    report_rows.append({
        "order_id": row["order_id"],
        "discrepancy_type": "VALUE_MISMATCH",
        "mismatched_columns": ", ".join(diff_cols),
        "source_values": " | ".join(src_parts),
        "target_values": " | ".join(tgt_parts)
    })

report_df = pd.DataFrame(report_rows).sort_values(["discrepancy_type", "order_id"])
report_df.to_csv("output/pandas_pg_mismatch_report.csv", index=False)
print(f"\nSaved {len(report_df)} discrepancies to output/pandas_pg_mismatch_report.csv")