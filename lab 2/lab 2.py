import time
import psycopg2
from faker import Faker
import random

DB_PARAMS = {
    "dbname": "lab_2",
    "user": "postgres",
    "password": "2005047739",
    "host": "localhost",
    "port": "5432"
}

fake = Faker('uk_UA')

def get_connection():
    return psycopg2.connect(**DB_PARAMS)

def create_star_schema(cursor):
    print("Створення схеми 'Зірка'...")
    cursor.execute("""
        DROP TABLE IF EXISTS star_fact_sales CASCADE;
        DROP TABLE IF EXISTS star_dim_product CASCADE;
        DROP TABLE IF EXISTS star_dim_customer CASCADE;
        DROP TABLE IF EXISTS star_dim_date CASCADE;

        CREATE TABLE star_dim_product (
            product_id SERIAL PRIMARY KEY,
            product_name VARCHAR(100),
            category_name VARCHAR(100),
            category_group VARCHAR(100)
        );

        CREATE TABLE star_dim_customer (
            customer_id SERIAL PRIMARY KEY,
            customer_name VARCHAR(100),
            city_name VARCHAR(100),
            country_name VARCHAR(100)
        );

        CREATE TABLE star_dim_date (
            date_id SERIAL PRIMARY KEY,
            full_date DATE,
            year INT,
            month INT,
            day_of_week VARCHAR(20)
        );

        CREATE TABLE star_fact_sales (
            sales_id SERIAL PRIMARY KEY,
            product_id INT REFERENCES star_dim_product(product_id),
            customer_id INT REFERENCES star_dim_customer(customer_id),
            date_id INT REFERENCES star_dim_date(date_id),
            quantity INT,
            total_amount NUMERIC(10, 2)
        );
    """)


def create_snowflake_schema(cursor):
    print("Створення схеми 'Сніжинка'...")
    cursor.execute("""
        DROP TABLE IF EXISTS snow_fact_sales CASCADE;
        DROP TABLE IF EXISTS snow_dim_product CASCADE;
        DROP TABLE IF EXISTS snow_dim_category CASCADE;
        DROP TABLE IF EXISTS snow_dim_customer CASCADE;
        DROP TABLE IF EXISTS snow_dim_city CASCADE;
        DROP TABLE IF EXISTS snow_dim_date CASCADE;

        CREATE TABLE snow_dim_category (
            category_id SERIAL PRIMARY KEY,
            category_name VARCHAR(100),
            category_group VARCHAR(100)
        );

        CREATE TABLE snow_dim_product (
            product_id SERIAL PRIMARY KEY,
            product_name VARCHAR(100),
            category_id INT REFERENCES snow_dim_category(category_id)
        );

        CREATE TABLE snow_dim_city (
            city_id SERIAL PRIMARY KEY,
            city_name VARCHAR(100),
            country_name VARCHAR(100)
        );

        CREATE TABLE snow_dim_customer (
            customer_id SERIAL PRIMARY KEY,
            customer_name VARCHAR(100),
            city_id INT REFERENCES snow_dim_city(city_id)
        );

        CREATE TABLE snow_dim_date (
            date_id SERIAL PRIMARY KEY,
            full_date DATE,
            year INT,
            month INT,
            day_of_week VARCHAR(20)
        );

        CREATE TABLE snow_fact_sales (
            sales_id SERIAL PRIMARY KEY,
            product_id INT REFERENCES snow_dim_product(product_id),
            customer_id INT REFERENCES snow_dim_customer(customer_id),
            date_id INT REFERENCES snow_dim_date(date_id),
            quantity INT,
            total_amount NUMERIC(10, 2)
        );
    """)


def populate_data(cursor):
    print("Наповнення даних (генерація ~50,000 фактів продажів)...")

    categories = [
        ("Електроніка", "Техніка"), ("Одяг", "Мода"),
        ("Книги", "Дозвілля"), ("Продукти", "Харчування"), ("Меблі", "Дім")
    ]
    cities = [("Київ", "Україна"), ("Львів", "Україна"), ("Одеса", "Україна"), ("Варшава", "Польща")]

    category_ids = []
    for cat_name, cat_group in categories:
        cursor.execute(
            "INSERT INTO snow_dim_category (category_name, category_group) VALUES (%s, %s) RETURNING category_id;",
            (cat_name, cat_group))
        category_ids.append((cursor.fetchone()[0], cat_name, cat_group))

    city_ids = []
    for city, country in cities:
        cursor.execute("INSERT INTO snow_dim_city (city_name, country_name) VALUES (%s, %s) RETURNING city_id;",
                       (city, country))
        city_ids.append((cursor.fetchone()[0], city, country))

    products = []
    for i in range(100):
        p_name = f"Товар_{i + 1}"
        cat_id, c_name, c_group = random.choice(category_ids)
        products.append((p_name, cat_id, c_name, c_group))

    customers = []
    for _ in range(500):
        c_name = fake.name()
        city_id, ct_name, cntry_name = random.choice(city_ids)
        customers.append((c_name, city_id, ct_name, cntry_name))

    star_product_ids = []
    for p_name, _, c_name, c_group in products:
        cursor.execute(
            "INSERT INTO star_dim_product (product_name, category_name, category_group) VALUES (%s, %s, %s) RETURNING product_id;",
            (p_name, c_name, c_group))
        star_product_ids.append(cursor.fetchone()[0])

    snow_product_ids = []
    for p_name, cat_id, _, _ in products:
        cursor.execute("INSERT INTO snow_dim_product (product_name, category_id) VALUES (%s, %s) RETURNING product_id;",
                       (p_name, cat_id))
        snow_product_ids.append(cursor.fetchone()[0])

    star_customer_ids = []
    for c_name, _, ct_name, cntry_name in customers:
        cursor.execute(
            "INSERT INTO star_dim_customer (customer_name, city_name, country_name) VALUES (%s, %s, %s) RETURNING customer_id;",
            (c_name, ct_name, cntry_name))
        star_customer_ids.append(cursor.fetchone()[0])

    snow_customer_ids = []
    for c_name, city_id, _, _ in customers:
        cursor.execute("INSERT INTO snow_dim_customer (customer_name, city_id) VALUES (%s, %s) RETURNING customer_id;",
                       (c_name, city_id))
        snow_customer_ids.append(cursor.fetchone()[0])

    date_ids = []
    for day in range(1, 101):
        f_date = fake.date_this_year()
        cursor.execute(
            "INSERT INTO star_dim_date (full_date, year, month, day_of_week) VALUES (%s, %s, %s, %s) RETURNING date_id;",
            (f_date, f_date.year, f_date.month, f_date.strftime('%A')))
        d_id = cursor.fetchone()[0]
        cursor.execute(
            "INSERT INTO snow_dim_date (date_id, full_date, year, month, day_of_week) VALUES (%s, %s, %s, %s, %s);",
            (d_id, f_date, f_date.year, f_date.month, f_date.strftime('%A')))
        date_ids.append(d_id)

    star_facts = []
    snow_facts = []
    for _ in range(50000):
        idx_p = random.randint(0, len(products) - 1)
        idx_c = random.randint(0, len(customers) - 1)
        d_id = random.choice(date_ids)
        qty = random.randint(1, 10)
        total = round(qty * random.uniform(10.0, 500.0), 2)

        star_facts.append((star_product_ids[idx_p], star_customer_ids[idx_c], d_id, qty, total))
        snow_facts.append((snow_product_ids[idx_p], snow_customer_ids[idx_c], d_id, qty, total))

    cursor.executemany(
        "INSERT INTO star_fact_sales (product_id, customer_id, date_id, quantity, total_amount) VALUES (%s, %s, %s, %s, %s);",
        star_facts)
    cursor.executemany(
        "INSERT INTO snow_fact_sales (product_id, customer_id, date_id, quantity, total_amount) VALUES (%s, %s, %s, %s, %s);",
        snow_facts)
    print("Дані успішно згенеровано та завантажено.")


def benchmark_queries(cursor):
    print("\nПОРІВНЯННЯ ПРОДУКТИВНОСТІ ЗАПИТІВ (OLAP):")
    print("   Завдання: Порахувати сумарну виручку за Категоріями товарів та Країнами клієнтів.")

    star_query = """
        SELECT 
            p.category_name,
            c.country_name,
            SUM(f.total_amount) AS total_revenue
        FROM star_fact_sales f
        JOIN star_dim_product p ON f.product_id = p.product_id
        JOIN star_dim_customer c ON f.customer_id = c.customer_id
        JOIN star_dim_date d ON f.date_id = d.date_id
        GROUP BY p.category_name, c.country_name;
    """

    start_time = time.time()
    for _ in range(10):
        cursor.execute(star_query)
        cursor.fetchall()
    star_time = (time.time() - start_time) / 10
    print(f"  Схема 'Зірка' (Star Schema):      {star_time:.5f} сек")

    snow_query = """
        SELECT 
            cat.category_name,
            city.country_name,
            SUM(f.total_amount) AS total_revenue
        FROM snow_fact_sales f
        JOIN snow_dim_product p ON f.product_id = p.product_id
        JOIN snow_dim_category cat ON p.category_id = cat.category_id
        JOIN snow_dim_customer c ON f.customer_id = c.customer_id
        JOIN snow_dim_city city ON c.city_id = city.city_id
        JOIN snow_dim_date d ON f.date_id = d.date_id
        GROUP BY cat.category_name, city.country_name;
    """

    start_time = time.time()
    for _ in range(10):
        cursor.execute(snow_query)
        cursor.fetchall()
    snow_time = (time.time() - start_time) / 10
    print(f"  Схема 'Сніжинка' (Snowflake Schema): {snow_time:.5f} сек")

    diff = ((snow_time - star_time) / star_time) * 100
    print(f"\nРезультат: Схема 'Зірка' швидша на {diff:.2f}% за рахунок зменшення кількості JOIN.")


def main():
    conn = get_connection()
    cursor = conn.cursor()
    try:
        create_star_schema(cursor)
        create_snowflake_schema(cursor)
        conn.commit()

        populate_data(cursor)
        conn.commit()

        benchmark_queries(cursor)

    except Exception as e:
        conn.rollback()
        print(f"Помилка: {e}")
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    main()