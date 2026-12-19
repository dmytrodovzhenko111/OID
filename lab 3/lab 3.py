import os
import json
import uuid
import random
from datetime import datetime, timezone
import psycopg2

os.environ['PGCLIENTENCODING'] = 'utf-8'

DB_PARAMS = {
    "dbname": "lab_0",
    "user": "postgres",
    "password": "2005047739",
    "host": "localhost",
    "port": "5432"
}

def get_connection():
    return psycopg2.connect(**DB_PARAMS, client_encoding='utf8')

def setup_database(cursor):
    print("Створення таблиць для відмовостійкого конвеєра")
    cursor.execute("""
        DROP TABLE IF EXISTS sensor_readings;
        DROP TABLE IF EXISTS dead_letter_queue;

        CREATE TABLE sensor_readings (
            event_id VARCHAR(50) PRIMARY KEY,
            sensor_id VARCHAR(20) NOT NULL,
            temperature NUMERIC(5, 2) NOT NULL,
            humidity NUMERIC(5, 2) NOT NULL,
            recorded_at TIMESTAMP NOT NULL
        );

        CREATE TABLE dead_letter_queue (
            dlq_id SERIAL PRIMARY KEY,
            raw_payload TEXT NOT NULL,
            error_reason VARCHAR(255) NOT NULL,
            failed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)


def generate_noisy_sensor_stream(num_events=100):
    print(f"Генерація потоку з {num_events} подій (включно з помилками та дублікатами)")
    stream = []
    valid_events_cache = []

    for i in range(num_events):
        if valid_events_cache and random.random() < 0.15:
            duplicate_event = random.choice(valid_events_cache)
            stream.append(duplicate_event)
            continue

        event_id = str(uuid.uuid4())
        sensor_id = f"SENS-{random.randint(1, 5):02d}"
        temp = round(random.uniform(18.0, 32.0), 2)
        hum = round(random.uniform(30.0, 70.0), 2)
        ts = datetime.now(timezone.utc).isoformat()

        fault_roll = random.random()

        if fault_roll < 0.06:
            stream.append("{corrupted_json_data: 12345")
            continue
        elif fault_roll < 0.12:
            temp = None
        elif fault_roll < 0.18:
            temp = 999.99
        elif fault_roll < 0.24:
            hum = "SENSOR_ERROR"

        payload = json.dumps({
            "event_id": event_id,
            "sensor_id": sensor_id,
            "temperature": temp,
            "humidity": hum,
            "recorded_at": ts
        })

        stream.append(payload)
        if fault_roll >= 0.24:
            valid_events_cache.append(payload)

    return stream

def validate_record(raw_payload):
    try:
        data = json.loads(raw_payload)
    except json.JSONDecodeError:
        return False, "JSONDecodeError: Некоректний формат JSON"

    required_fields = ["event_id", "sensor_id", "temperature", "humidity", "recorded_at"]
    for field in required_fields:
        if field not in data or data[field] is None:
            return False, f"MissingFieldError: Відсутнє або порожнє поле '{field}'"

    try:
        temp = float(data["temperature"])
        hum = float(data["humidity"])
    except (ValueError, TypeError):
        return False, "TypeError: Температура або вологість не є числом"

    if not (-50.0 <= temp <= 100.0):
        return False, f"OutOfRangeError: Аномальна температура ({temp}°C)"
    if not (0.0 <= hum <= 100.0):
        return False, f"OutOfRangeError: Некоректна вологість ({hum}%)"

    data["temperature"] = temp
    data["humidity"] = hum
    return True, data

def run_pipeline(cursor, stream):
    print("Запуск обробки потоку через конвеєр")
    stats = {
        "total": len(stream),
        "inserted": 0,
        "duplicates_ignored": 0,
        "dlq_routed": 0
    }

    insert_valid_sql = """
        INSERT INTO sensor_readings (event_id, sensor_id, temperature, humidity, recorded_at)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING;
    """

    insert_dlq_sql = """
        INSERT INTO dead_letter_queue (raw_payload, error_reason)
        VALUES (%s, %s);
    """

    for raw_event in stream:
        is_valid, result = validate_record(raw_event)

        if is_valid:
            cursor.execute(insert_valid_sql, (
                result["event_id"],
                result["sensor_id"],
                result["temperature"],
                result["humidity"],
                result["recorded_at"]
            ))
            if cursor.rowcount == 1:
                stats["inserted"] += 1
            else:
                stats["duplicates_ignored"] += 1
        else:
            cursor.execute(insert_dlq_sql, (raw_event, result))
            stats["dlq_routed"] += 1

    return stats

def print_report(cursor, stats):
    print("\n" + "=" * 50)
    print("ЗВІТ ПРО РОБОТУ ВІДМОВОСТІЙКОГО КОНВЕЄРА")
    print("=" * 50)
    print(f"Всього отримано пакетів:        {stats['total']}")
    print(f"Успішно збережено в БД:      {stats['inserted']}")
    print(f"Проігноровано дублікатів:    {stats['duplicates_ignored']} (Ідемпотентність)")
    print(f"Відправлено в карантин (DLQ): {stats['dlq_routed']}")
    print("=" * 50)

    print("\nПриклади перехоплених помилок у таблиці dead_letter_queue:")
    cursor.execute("""
        SELECT error_reason, COUNT(*) 
        FROM dead_letter_queue 
        GROUP BY error_reason;
    """)
    for reason, count in cursor.fetchall():
        print(f"  • {reason}: {count} шт.")

def main():
    conn = get_connection()
    cursor = conn.cursor()
    try:
        setup_database(cursor)
        conn.commit()

        event_stream = generate_noisy_sensor_stream(num_events=500)

        stats = run_pipeline(cursor, event_stream)
        conn.commit()

        print("\nТЕСТ ІДЕМПОТЕНТНОСТІ: Повторна відправка того ж самого потоку")
        stats_retry = run_pipeline(cursor, event_stream)
        conn.commit()
        print(f"   Нових записів додано при повторі: {stats_retry['inserted']} (очікується 0)")
        print(f"   Дублікатів відфільтровано:       {stats_retry['duplicates_ignored']}")

        print_report(cursor, stats)

    except Exception as e:
        conn.rollback()
        print(f"Критичний збій: {e}")
    finally:
        cursor.close()
        conn.close()

if __name__ == "__main__":
    main()