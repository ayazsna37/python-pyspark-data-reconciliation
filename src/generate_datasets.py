import os
import pandas as pd

os.makedirs("data", exist_ok=True)

N = 50_000
cities = ["Jaipur", "Delhi", "Mumbai", "Bengaluru", "Pune"]
statuses = ["Completed", "Shipped", "Processing"]

rows = []
for i in range(1, N + 1):
    rows.append({
        "order_id": f"ORD-{i:06d}",
        "customer_id": f"CUST-{(i % 5000) + 1:04d}",
        "city": cities[i % 5],
        "status": statuses[i % 3],
        "amount": round(50.0 + (i % 500) * 1.25, 2),
    })

src_df = pd.DataFrame(rows)

# Inject 5 untouched NULL cities on BOTH sides (should match cleanly)
src_df.loc[100:104, "city"] = None

# Create Target as a copy of Source, then inject known ETL defects
tgt_df = src_df.copy()

# 1. Inject 20 VALUE_MISMATCH records (indices 10..29)
tgt_df.loc[10:19, "amount"] = (tgt_df.loc[10:19, "amount"] + 15.50).round(2)  # 10 amount changes
tgt_df.loc[20:24, "status"] = "Cancelled"                                    # 5 status changes
tgt_df.loc[25:27, "city"] = "Hyderabad"                                      # 3 city changes
tgt_df.loc[28:29, "city"] = None                                             # 2 non-NULL -> NULL changes

# 2. Inject 12 MISSING_IN_TARGET records (drop indices 40..51)
tgt_df = tgt_df.drop(index=range(40, 52)).reset_index(drop=True)

# 3. Inject 8 EXTRA_IN_TARGET records (ORD-050001 .. ORD-050008)
extra_rows = [
    {
        "order_id": f"ORD-{N + j:06d}",
        "customer_id": f"CUST-{9000 + j}",
        "city": "Surat",
        "status": "Completed",
        "amount": round(120.0 + j * 10.0, 2),
    }
    for j in range(1, 9)
]
tgt_df = pd.concat([tgt_df, pd.DataFrame(extra_rows)], ignore_index=True)

src_df.to_csv("data/source_orders.csv", index=False)
tgt_df.to_csv("data/target_orders.csv", index=False)

print(f"Generated data/source_orders.csv ({len(src_df):,} rows)")
print(f"Generated data/target_orders.csv ({len(tgt_df):,} rows)")