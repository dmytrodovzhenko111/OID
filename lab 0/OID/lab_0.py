import psycopg2

DB_PARAMS = {
    "dbname": "lab_0",
    "user": "postgres",
    "password": "2005047739",
    "host": "localhost",
    "port": "5432"
}


def get_connection():
    return psycopg2.connect(**DB_PARAMS)

def select_users_by_age(min_age=25):
    print(f"\n---1. ВИБІРКА: Користувачі старші за {min_age} років ---")
    query = "SELECT id, name, email, age, created_at FROM users WHERE age > %s ORDER BY age;"

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (min_age,))
            rows = cursor.fetchall()

            if not rows:
                print("Користувачів не знайдено.")
                return None

            for row in rows:
                print(f"ID: {row[0]} | Ім'я: {row[1]:<25} | Email: {row[2]:<30} | Вік: {row[3]}")

            return rows[0][0]


def update_user_email(user_id, new_email):
    print(f"\n---2. ЗМІНА: Оновлення email для ID = {user_id} ---")
    query = "UPDATE users SET email = %s WHERE id = %s;"

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (new_email, user_id))
            conn.commit()
            print(f"Успішно оновлено рядків: {cursor.rowcount}")

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT id, name, email FROM users WHERE id = %s;", (user_id,))
            updated_user = cursor.fetchone()
            print(f"Оновлений запис: {updated_user}")


def delete_user_by_id(user_id):
    print(f"\n---3. ВИДАЛЕННЯ: Видалення користувача з ID = {user_id} ---")
    query = "DELETE FROM users WHERE id = %s;"

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (user_id,))
            conn.commit()
            print(f"✅ Успішно видалено рядків: {cursor.rowcount}")

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT * FROM users WHERE id = %s;", (user_id,))
            result = cursor.fetchone()
            if result is None:
                print(f"Перевірка: Користувача з ID = {user_id} більше немає в БД.")

def main():
    try:
        target_id = select_users_by_age(min_age=25)

        if target_id:
            new_test_email = f"updated_user_{target_id}@test.com"
            update_user_email(target_id, new_test_email)

            delete_user_by_id(target_id)
        else:
            print("База даних порожня. Спочатку заповни її даними!")

    except Exception as error:
        print(f"Помилка при виконанні запитів: {error}")


if __name__ == "__main__":
    main()