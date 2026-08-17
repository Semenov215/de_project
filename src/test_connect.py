import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

try:
    connection = psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        host=os.getenv("DB_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT")
    )
    cursor = connection.cursor()
    cursor.execute("SELECT version();")
    db_version = cursor.fetchone()
    print(f"Успешное подключение! Версия PostgreSQL: {db_version[0]}")

    cursor.close()
    connection.close()

except Exception as error:
    print(f"Ошибка при подключении к БД: {error}")