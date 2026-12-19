import os
import time
import numpy as np
import pandas as pd

NUM_ROWS = 1_000_000
CSV_FILE = "transactions.csv"
PARQUET_SNAPPY = "transactions_snappy.parquet"
PARQUET_GZIP = "transactions_gzip.parquet"

# def generate_dataset():
#     print(f"Генерація {NUM_ROWS:,} рядків даних...")
#     start_time = time.time()
#     categories = ["Electronics", "Clothing", "Food", "Books", "Home & Kitchen"]
#     df = pd.DataFrame(
#         {
#             "transaction_id": np.arange(1, NUM_ROWS + 1),
#             "user_id": np.random.randint(1000, 99999, size=NUM_ROWS),
#             "category": np.random.choice(categories, size=NUM_ROWS),
#             "amount": np.round(np.random.uniform(5.0, 1000.0, size=NUM_ROWS), 2),
#             "timestamp": pd.date_range(
#                 start="2026-01-01", periods=NUM_ROWS, freq="s"
#             ),
#         }
#     )
#     df.to_csv(CSV_FILE, index=False)
#     print(
#         f"CSV створено за {time.time() - start_time:.2f} сек. Файл: {CSV_FILE}\n"
#     )

def convert_to_parquet():
    print("Перетворення CSV -> Parquet...")
    df = pd.read_csv(CSV_FILE)
    df.to_parquet(PARQUET_SNAPPY, engine="pyarrow", compression="snappy")
    df.to_parquet(PARQUET_GZIP, engine="pyarrow", compression="gzip")
    print("Файли Parquet успішно створено.\n")

def compare_file_sizes():
    print("ПОРІВНЯННЯ РОЗМІРІВ ФАЙЛІВ:")
    size_csv = os.path.getsize(CSV_FILE) / (1024 * 1024)
    size_snappy = os.path.getsize(PARQUET_SNAPPY) / (1024 * 1024)
    size_gzip = os.path.getsize(PARQUET_GZIP) / (1024 * 1024)
    print(f"  • CSV:                {size_csv:.2f} MB")
    print(
        f"  • Parquet (Snappy):   {size_snappy:.2f} MB (стиснення в ~{size_csv / size_snappy:.1f}x разів)"
    )
    print(
        f"  • Parquet (GZIP):     {size_gzip:.2f} MB (стиснення в ~{size_csv / size_gzip:.1f}x разів)\n"
    )

def run_analytical_query():
    print("ПОРІВНЯННЯ ПРОДУКТИВНОСТІ ЗАПИТІВ:")
    print("Запит: Підрахунок сумарної виручки (amount) за кожною категорією (GROUP BY category)\n")
    start_time = time.time()
    df_csv = pd.read_csv(CSV_FILE, usecols=["category", "amount"])
    result_csv = df_csv.groupby("category")["amount"].sum()
    csv_time = time.time() - start_time
    print(f"Час виконання на CSV:               {csv_time:.4f} сек")
    start_time = time.time()
    df_parquet = pd.read_parquet(PARQUET_SNAPPY, columns=["category", "amount"])
    result_parquet = df_parquet.groupby("category")["amount"].sum()
    parquet_time = time.time() - start_time
    print(f"Час виконання на Parquet (Snappy): {parquet_time:.4f} сек")
    speedup = csv_time / parquet_time if parquet_time > 0 else 0
    print(f"\nParquet виявився швидшим у {speedup:.1f} разів!")

def main():
    # generate_dataset()
    convert_to_parquet()
    compare_file_sizes()
    run_analytical_query()

if __name__ == "__main__":
    main()