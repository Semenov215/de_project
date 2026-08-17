import os
import requests
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

# 1. Получение данных из API
API_URL = "https://api.openbrewerydb.org/v1/breweries?per_page=10"
response = requests.get(API_URL)
response.raise_for_status()
data = response.json()

print(f"Получено {len(data)} записей из API.")

# 2. Подключение к БД
conn = psycopg2.connect(
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
    host=os.getenv("DB_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432")
)
cursor = conn.cursor()

# 3. DDL: Создаем табличную схему для сырых данных (Raw Data Layer)
cursor.execute("""
    CREATE TABLE IF NOT EXISTS raw_breweries (
        id VARCHAR(255) PRIMARY KEY,
        name VARCHAR(255),
        brewery_type VARCHAR(100),
        city VARCHAR(100),
        state VARCHAR(100),
        country VARCHAR(100),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
""")

# 4. DML: Вставка данных (Используем ON CONFLICT для идемпотентности)
insert_query = """
    INSERT INTO raw_breweries (id, name, brewery_type, city, state, country)
    VALUES %s
    ON CONFLICT (id) DO UPDATE 
    SET name = EXCLUDED.name,
        brewery_type = EXCLUDED.brewery_type,
        city = EXCLUDED.city,
        state = EXCLUDED.state,
        country = EXCLUDED.country;
"""

records = [
    (item["id"], item["name"], item["brewery_type"], item["city"], item["state"], item["country"])
    for item in data
]

execute_values(cursor, insert_query, records)
conn.commit()

print("Данные успешно записаны в PostgreSQL (таблица raw_breweries)!")

cursor.close()
conn.close()