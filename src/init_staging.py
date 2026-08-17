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

# 1. Создаем изолированную схему staging
cursor.execute("CREATE SCHEMA IF NOT EXISTS staging;")

# 2. Создаем очищенную таблицу в схеме staging
cursor.execute("""
    CREATE TABLE IF NOT EXISTS staging.stg_breweries (
        brewery_id VARCHAR(255) PRIMARY KEY,
        brewery_name VARCHAR(255) NOT NULL,
        brewery_type VARCHAR(50) NOT NULL,
        city VARCHAR(100) DEFAULT 'Unknown',
        state VARCHAR(100) DEFAULT 'N/A',
        country VARCHAR(100) NOT NULL,
        processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
""")

# 3. Трансформируем и переносим данные из raw в staging (ELT-подход)
cursor.execute("""
    INSERT INTO staging.stg_breweries (brewery_id, brewery_name, brewery_type, city, state, country)
    SELECT 
        id AS brewery_id,
        TRIM(name) AS brewery_name,
        LOWER(TRIM(brewery_type)) AS brewery_type,
        COALESCE(NULLIF(TRIM(city), ''), 'Unknown') AS city,
        COALESCE(NULLIF(TRIM(state), ''), 'N/A') AS state,
        TRIM(country) AS country
    FROM raw_breweries
    ON CONFLICT (brewery_id) DO UPDATE
    SET brewery_name = EXCLUDED.brewery_name,
        brewery_type = EXCLUDED.brewery_type,
        city = EXCLUDED.city,
        state = EXCLUDED.state,
        country = EXCLUDED.country,
        processed_at = CURRENT_TIMESTAMP;
""")

conn.commit()
print("Схема staging и очищенная таблица stg_breweries успешно созданы и заполнены!")

cursor.close()
conn.close()