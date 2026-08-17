import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

conn = psycopg2.connect(
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
    host=os.getenv("DB_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT")
)
cursor = conn.cursor()

# 1. Создаем схему для витрин данных
cursor.execute("CREATE SCHEMA IF NOT EXISTS marts;")

# 2. Создаем таблицу-витрину агрегатов по странам и типам
cursor.execute("""
    CREATE TABLE IF NOT EXISTS marts.fact_brewery_summary (
        country VARCHAR(100),
        brewery_type VARCHAR(50),
        total_breweries INT,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (country, brewery_type)
    );
""")

# 3. Агрегируем данные из staging в витрину (ELT)
cursor.execute("""
    INSERT INTO marts.fact_brewery_summary (country, brewery_type, total_breweries)
    SELECT 
        country,
        brewery_type,
        COUNT(brewery_id) AS total_breweries
    FROM staging.stg_breweries
    GROUP BY country, brewery_type
    ON CONFLICT (country, brewery_type) DO UPDATE
    SET total_breweries = EXCLUDED.total_breweries,
        updated_at = CURRENT_TIMESTAMP;
""")

conn.commit()
print("Витрина marts.fact_brewery_summary успешно обновлена!")

cursor.close()
conn.close()