import psycopg2
from config import DB_CONFIG

def get_connection():
    try:
        conn = psycopg2.connect(
            host=DB_CONFIG["host"],
            port=DB_CONFIG["port"],
            database=DB_CONFIG["database"],
            user=DB_CONFIG["user"],
            password=DB_CONFIG["password"]
        )
        print("✅ Database connection established.")
        return conn

    except Exception as e:
        print("❌ Database connection failed:", e)
        return None
    
    


if __name__ == "__main__":
    conn = get_connection()