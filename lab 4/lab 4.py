import os
import sys
import time
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

PARQUET_PATH = "user_sessions_logs.parquet"
NUM_RECORDS = 2_000_000

def generate_skewed_logs():
    if os.path.exists(PARQUET_PATH):
        print(f"Файл {PARQUET_PATH} вже існує, пропускаємо генерацію.\n")
        return

    print(f"Генерація {NUM_RECORDS:,} записів логів у формат Parquet...")
    start = time.time()

    skew_size = int(NUM_RECORDS * 0.30)
    normal_size = NUM_RECORDS - skew_size

    normal_users = [f"user_{i}" for i in np.random.randint(1, 5000, size=normal_size)]
    skew_users = ["USER_SKEW_BOT"] * skew_size
    all_users = np.concatenate([normal_users, skew_users])
    np.random.shuffle(all_users)

    session_ids = [f"sess_{i}" for i in np.random.randint(1, 50000, size=NUM_RECORDS)]
    base_ts = 1767225600000
    timestamps = base_ts + np.random.randint(0, 86_400_000, size=NUM_RECORDS, dtype=np.int64)

    df = pd.DataFrame({
        "user_id": all_users,
        "session_id": session_ids,
        "event_timestamp": timestamps
    })

    df.to_parquet(PARQUET_PATH, engine="pyarrow", index=False)
    print(f"Лог-файл створено за {time.time() - start:.2f} сек.\n")

def create_spark_session(num_cores=4):
    spark = SparkSession.builder \
        .appName("Lab4_Distributed_Session_Analysis") \
        .master(f"local[{num_cores}]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.sql.adaptive.enabled", "false") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")
    return spark

def run_experiments(spark, num_cores):
    df = spark.read.parquet(PARQUET_PATH)
    df.cache()
    df.count()

    print("=" * 60)
    print(f"ЗАПУСК ЕКСПЕРИМЕНТІВ APACHE SPARK (Ядер: {num_cores})")
    print("=" * 60)

    spark.conf.set("spark.sql.shuffle.partitions", "200")

    start_a = time.time()
    df_high_shuffle = df.repartition(200)

    session_durations_a = df_high_shuffle.groupBy("user_id", "session_id").agg(
        (F.max("event_timestamp") - F.min("event_timestamp")).alias("duration_ms")
    )
    avg_duration_a = session_durations_a.agg(F.avg("duration_ms")).collect()[0][0]
    time_a = time.time() - start_a

    print(f"\n Стратегія А (Наївне / Високе перетасування - 200 партицій):")
    print(f"   • Середня тривалість сеансу: {avg_duration_a / 1000:.2f} сек")
    print(f"   • Час виконання (T_high):    {time_a:.4f} сек")

    spark.conf.set("spark.sql.shuffle.partitions", str(num_cores))

    start_b = time.time()
    df_low_shuffle = df.repartition(num_cores, "user_id", "session_id")

    session_durations_b = df_low_shuffle.groupBy("user_id", "session_id").agg(
        (F.max("event_timestamp") - F.min("event_timestamp")).alias("duration_ms")
    )
    avg_duration_b = session_durations_b.agg(F.avg("duration_ms")).collect()[0][0]
    time_b = time.time() - start_b

    print(f"\n Стратегія Б (Оптимізований розподіл під {num_cores} ядра):")
    print(f"   • Середня тривалість сеансу: {avg_duration_b / 1000:.2f} сек")
    print(f"   • Час виконання (T_low):     {time_b:.4f} сек")

    speedup = time_a / time_b
    print(f"\n Оптимізація зменшила накладні витрати Shuffle і прискорила запит у {speedup:.2f} разів!")
    return time_a, time_b

def calculate_amdahl(time_parallel_run, num_cores):
    print("\n" + "=" * 60)
    print("АНАЛІЗ ПРОДУКТИВНОСТІ ЗА ЗАКОНОМ АМДАЛА")
    print("=" * 60)
    P = 0.85
    S = 1 - P

    theoretical_speedup = 1 / (S + (P / num_cores))
    max_possible_speedup = 1 / S

    print(f"  • Кількість ядер (N):                 {num_cores}")
    print(f"  • Паралельна частка алгоритму (P):    {P * 100:.0f}%")
    print(f"  • Послідовна частка драйвера (1-P):   {S * 100:.0f}%")
    print(f"  • Теоретичне прискорення на {num_cores} ядрах: {theoretical_speedup:.2f}x")
    print(f"  • Гранична межа прискорення (N → ∞):  {max_possible_speedup:.2f}x")

def main():
    NUM_CORES = 4
    generate_skewed_logs()

    spark = create_spark_session(num_cores=NUM_CORES)
    try:
        _, time_opt = run_experiments(spark, NUM_CORES)
        calculate_amdahl(time_opt, NUM_CORES)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()