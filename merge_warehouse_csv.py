import os
import glob
import pandas as pd

BASE_PATH = "data/output_data/warehouse"
OUTPUT_PATH = "data/output_data/warehouse_single"

tables = [
    "fact_transactions",
    "dim_customer",
    "dim_product",
    "dim_payment",
    "dim_device",
    "dim_location",
    "dim_time"
]

os.makedirs(OUTPUT_PATH, exist_ok=True)

for table in tables:
    table_path = os.path.join(BASE_PATH, table)
    csv_files = glob.glob(os.path.join(table_path, "part-*.csv"))

    if not csv_files:
        print(f"No CSV files found for {table}")
        continue

    df_list = []
    for file in csv_files:
        try:
            df = pd.read_csv(file)
            df_list.append(df)
        except Exception as e:
            print(f"Error reading {file}: {e}")

    if df_list:
        final_df = pd.concat(df_list, ignore_index=True)
        final_df = final_df.drop_duplicates()

        output_file = os.path.join(OUTPUT_PATH, f"{table}.csv")
        final_df.to_csv(output_file, index=False)

        print(f"Saved {table} -> {output_file}")