import psycopg2
import os


# Database connection parameters
# conn_params = {
#     "host": "fraud-postgres",
#     "port": 5432,
#     "database": os.getenv("fraud_dw"),
#     "user": os.getenv("postgres"),
#     "password": os.getenv("postgres")
# }
conn_params = {
    "host": "fraud-postgres",
    "port": 5432,
    "database": "fraud_dw",
    "user": "postgres",
    "password": "postgres"
}

# SQL commands to create schema and tables
create_schema_sql = """
CREATE SCHEMA IF NOT EXISTS dw;
"""

create_tables_sql = [
    """
    CREATE TABLE IF NOT EXISTS dw.dim_customer (
        customer_id VARCHAR PRIMARY KEY,
        customer_age INTEGER,
        customer_location VARCHAR,
        account_age_days INTEGER
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS dw.dim_product (
        product_id SERIAL PRIMARY KEY,
        product_category VARCHAR UNIQUE
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS dw.dim_payment (
        payment_id SERIAL PRIMARY KEY,
        payment_method VARCHAR UNIQUE
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS dw.dim_device (
        device_id SERIAL PRIMARY KEY,
        device_used VARCHAR UNIQUE
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS dw.dim_location (
        location_id SERIAL PRIMARY KEY,
        customer_location VARCHAR,
        shipping_address VARCHAR,
        billing_address VARCHAR,
        address_mismatch INTEGER
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS dw.dim_time (
        time_id SERIAL PRIMARY KEY,
        transaction_date DATE,
        transaction_hour INTEGER,
        transaction_day_of_week INTEGER,
        transaction_month INTEGER
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS dw.fact_transactions (
        transaction_id VARCHAR PRIMARY KEY,
        customer_id VARCHAR,
        transaction_amount DOUBLE PRECISION,
        quantity INTEGER,
        avg_item_price DOUBLE PRECISION,
        transaction_duration DOUBLE PRECISION,
        login_attempts INTEGER,
        account_balance DOUBLE PRECISION,
        balance_ratio DOUBLE PRECISION,
        high_amount_flag INTEGER,
        is_night INTEGER,
        high_login_attempts INTEGER,
        new_account INTEGER,
        address_mismatch INTEGER,
        fraud_risk_score DOUBLE PRECISION,
        risk_level VARCHAR,
        is_fraud INTEGER,
        transaction_date DATE,
        transaction_hour INTEGER,
        transaction_day_of_week INTEGER,
        transaction_month INTEGER,
        payment_method VARCHAR,
        product_category VARCHAR,
        device_used VARCHAR,
        customer_location VARCHAR
    );
    """
]

# Connect and execute schema creation
try:
    conn = psycopg2.connect(**conn_params)
    cur = conn.cursor()
    cur.execute(create_schema_sql)
    for sql in create_tables_sql:
        cur.execute(sql)
    conn.commit()
    print("Schema and tables created successfully.")
except Exception as e:
    print(f"Error creating schema/tables: {e}")
finally:
    cur.close()
    conn.close()