import glob
import pandas as pd
from psycopg2.extras import execute_values
from db import get_connection
from config import DATA_PATH

conn = get_connection()

if conn is None:
    exit()

cursor = conn.cursor()

# Create schema
cursor.execute("CREATE SCHEMA IF NOT EXISTS dw;")
conn.commit()

# ❌ حذفنا dim_time
tables = {
    "dim_customer": f"{DATA_PATH}/dim_customer.csv",
    "dim_product": f"{DATA_PATH}/dim_product.csv",
    "dim_payment": f"{DATA_PATH}/dim_payment.csv",
    "dim_device": f"{DATA_PATH}/dim_device.csv",
    "dim_location": f"{DATA_PATH}/dim_location.csv",
    "fact_transactions": f"{DATA_PATH}/fact_transactions.csv"
}


# تحويل types من pandas → postgres
def map_dtype(dtype):
    if "int" in str(dtype):
        return "BIGINT"
    elif "float" in str(dtype):
        return "FLOAT"
    else:
        return "TEXT"


for table, path in tables.items():

    print(f"\n📂 Processing: {table}")

    files = glob.glob(path)

    if not files:
        print(f"❌ No files found: {path}")
        continue

    df = pd.concat([pd.read_csv(f) for f in files])

    # تنظيف NaN
    df = df.fillna("")

    # 🔥 امسح الجدول القديم
    cursor.execute(f"DROP TABLE IF EXISTS dw.{table};")
    conn.commit()

    # إنشاء الجدول
    cols = ",".join([
        f'"{col}" {map_dtype(df[col].dtype)}'
        for col in df.columns
    ])

    cursor.execute(f"""
        CREATE TABLE dw.{table} (
            {cols}
        );
    """)
    conn.commit()

    # إدخال البيانات (سريع)
    values = [tuple(x) for x in df.to_numpy()]

    insert_query = f"""
        INSERT INTO dw.{table} VALUES %s
    """

    execute_values(cursor, insert_query, values)

    conn.commit()

    print(f"✅ Loaded {table} ({len(df)} rows)")

cursor.close()
conn.close()

print("\n🚀 DWH LOADING DONE SUCCESSFULLY")