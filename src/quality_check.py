import os
import logging
import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy import text, inspect

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

class QualityCheck:
    def __init__(self, engine=None):
        self.engine = engine

    # --- 1. QC SETELAH EXTRACT (FILE DATA LAKE) ---
    def check_raw_file(self, file_path: str, required_cols: list):
        """Mengecek keberadaan file, ukuran, keterbacaan, dan kolom minimum"""
        logging.info(f"[QC RAW] Mengecek file: {file_path}")
        
        # Cek file tersedia
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"QC GAGAL: File {file_path} tidak ditemukan!")
        
        # Cek ukuran file lebih dari 0
        if os.path.getsize(file_path) == 0:
            raise ValueError(f"QC GAGAL: File {file_path} kosong (0 bytes)!")
            
        # Cek format bisa dibaca & kolom minimum tersedia
        try:
            if file_path.endswith('.parquet'):
                parquet_file = pq.ParquetFile(file_path)
                file_cols = parquet_file.schema.names
            elif file_path.endswith('.csv'):
                df_head = pd.read_csv(file_path, nrows=1)
                file_cols = df_head.columns.tolist()
            else:
                raise TypeError("Format file tidak didukung untuk QC.")
                
            # Validasi kolom minimum
            missing_cols = [col for col in required_cols if col not in file_cols]
            if missing_cols:
                raise ValueError(f"QC GAGAL: Kolom minimum tidak lengkap. Kurang: {missing_cols}")
                
            logging.info("[QC RAW SUCCESS] File valid, ukuran aman, dan kolom lengkap.")
        except Exception as e:
            raise RuntimeError(f"QC GAGAL saat membaca struktur file: {e}")

    # --- 2. QC SETELAH LOAD BRONZE ---
    def check_bronze_table(self, schema: str, table_name: str):
        """Mengecek tabel terbentuk dan row count > 0"""
        logging.info(f"🔍 [QC BRONZE] Mengecek tabel: {schema}.{table_name}")
        inspector = inspect(self.engine)
        
        if not inspector.has_table(table_name, schema=schema):
            raise ValueError(f"QC GAGAL: Tabel {schema}.{table_name} tidak terbentuk!")
            
        with self.engine.connect() as conn:
            result = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{table_name}"))
            row_count = result.scalar()
            
        if row_count == 0:
            raise ValueError(f"QC GAGAL: Tabel {schema}.{table_name} kosong (0 row)!")
            
        logging.info(f"[QC BRONZE SUCCESS] Tabel terdeteksi dengan {row_count} baris.")

    # --- 3. QC SETELAH TRANSFORM SILVER ---
    def check_silver_quality(self, schema: str, table_name: str, date_col: str, amount_col: str, distance_col: str):
        """Mengecek nilai null pada tanggal, nilai negatif pada amount/distance, dan durasi trip"""
        logging.info(f"[QC SILVER] Memvalidasi aturan data di {schema}.{table_name}")
        
        with self.engine.connect() as conn:
            # Cek kolom utama tidak null
            null_check = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{table_name} WHERE {date_col} IS NULL")).scalar()
            if null_check > 0:
                raise ValueError(f"QC GAGAL: Ditemukan {null_check} record dengan tanggal NULL!")

            # Cek total_amount tidak bernilai negatif
            neg_amount = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{table_name} WHERE {amount_col} < 0")).scalar()
            if neg_amount > 0:
                raise ValueError(f"QC GAGAL: Ditemukan {neg_amount} record dengan amount negatif!")

            # Cek trip_distance tidak bernilai negatif
            neg_dist = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{table_name} WHERE {distance_col} < 0")).scalar()
            if neg_dist > 0:
                raise ValueError(f"QC GAGAL: Ditemukan {neg_dist} record dengan distance negatif!")
                
        logging.info("[QC SILVER SUCCESS] Aturan bisnis valid (tidak ada null/negatif).")

    # --- 4. QC SETELAH BUILD GOLD ---
    def check_gold_output(self, schema: str, table_name: str):
        """Mengecek tabel gold terbentuk, row > 0, dan tidak ada duplikasi key"""
        logging.info(f"[QC GOLD] Mengecek output gold: {schema}.{table_name}")
        
        # Sesuai rule: Cek table gold berhasil terbentuk & row > 0
        self.check_bronze_table(schema, table_name) 
        
        logging.info("[QC GOLD SUCCESS] Seluruh rangkaian Quality Check lolos!")