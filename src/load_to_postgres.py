import io
import logging
import pyarrow.parquet as pq
from abc import ABC, abstractmethod
from sqlalchemy import text, inspect

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

class Loader(ABC):
    def __init__(self, engine, path: str, output_path: str):
        self.engine = engine
        self.path = path
        self.path_data = output_path

    @abstractmethod
    def loadCSV(self, sql_script_path: str, table_name: str, schema: str = "bronze"):
        pass

    @abstractmethod
    def loadParquet(self, table_name: str, schema: str = "bronze"):
        pass

class BronzeLoader(Loader):
    def __init__(self, engine, path_data: str = None):
        self.engine = engine
        self.path_data = path_data

    def _table_exists_with_data(self, schema: str, table_name: str) -> bool:
        """Fungsi pembantu untuk cek apakah tabel sudah ada dan ada isinya"""
        inspector = inspect(self.engine)
        if inspector.has_table(table_name, schema=schema):
            with self.engine.connect() as conn:
                result = conn.execute(text(f"SELECT EXISTS (SELECT 1 FROM {schema}.{table_name} LIMIT 1)"))
                return result.scalar()
        return False

    def loadCSV(self, sql_script_path: str, table_name: str, schema: str = "bronze"):
        if self._table_exists_with_data(schema, table_name):
            logging.info(f"--> [SKIPPED] Tabel {schema}.{table_name} sudah terisi data.")
            return
        
        logging.info(f"Mengeksekusi SQL Script untuk load CSV: {sql_script_path}")
        self.execute_sql(sql_script_path)

    def loadParquet(self, table_name: str, schema: str = "bronze"):
        if not self.path_data:
            raise ValueError("Jalur file parquet belum dikonfigurasi.")

        logging.info(f"Membaca file Parquet: {self.path_data}")
        parquet_file = pq.ParquetFile(self.path_data)
        
        is_first_chunk = True
        total_rows = 0

        # Ambil raw connection database untuk DDL dan COPY
        raw_conn = self.engine.raw_connection()
        try:
            with raw_conn.cursor() as cursor:
                for batch in parquet_file.iter_batches(batch_size=500000):
                    df_chunk = batch.to_pandas()

                    # Konversi integer yang punya null values
                    target_int_cols = ['VendorID', 'passenger_count', 'RatecodeID', 'payment_type']
                    for col in target_int_cols:
                        if col in df_chunk.columns:
                            df_chunk[col] = df_chunk[col].astype('Int64')
                            
                    if is_first_chunk:
                        logging.info(f"[RERUN SAFETY] Menyiapkan tabel {schema}.{table_name}")
                        
                        # Mapping tipe data Pandas ke Postgres SQL secara native (Bypass to_sql total)
                        type_map = {
                            'int64': 'BIGINT',
                            'Int64': 'BIGINT',
                            'float64': 'DOUBLE PRECISION',
                            'object': 'TEXT',
                            'string': 'TEXT',
                            'datetime64[ns]': 'TIMESTAMP',
                            'datetime64[us]': 'TIMESTAMP',
                            'bool': 'BOOLEAN'
                        }
                        
                        columns_sql = []
                        for col, dtype in df_chunk.dtypes.items():
                            pg_type = type_map.get(str(dtype), 'TEXT')
                            columns_sql.append(f'"{col}" {pg_type}')
                        
                        # Buat tabel jika belum ada
                        create_table_sql = f'CREATE TABLE IF NOT EXISTS {schema}.{table_name} ({", ".join(columns_sql)});'
                        cursor.execute(create_table_sql)
                        
                        # Truncate tabel jika sudah ada (untuk keperluan re-run)
                        cursor.execute(f'TRUNCATE TABLE {schema}.{table_name};')
                        is_first_chunk = False
                    
                    # Streaming data lewat buffer CSV dan COPY PostgreSQL
                    output = io.StringIO()
                    df_chunk.to_csv(output, sep='\t', header=False, index=False, na_rep='\\N')
                    output.seek(0)
                    
                    cursor.copy_expert(
                        f"COPY {schema}.{table_name} FROM STDIN WITH (FORMAT CSV, DELIMITER '\t', NULL '\\N')", 
                        output
                    )
                    
                    total_rows += len(df_chunk)
                    logging.info(f"[COPY SUCCESS] Total {total_rows} baris masuk ke database...")
                
                raw_conn.commit()
                logging.info(f"Selesai! Total {total_rows} baris masuk ke {schema}.{table_name}")
                
        except Exception as e:
            raw_conn.rollback()
            logging.error(f"Error saat loading data: {e}")
            raise e
        finally:
            raw_conn.close()
    def execute_sql(self, target_path: str):
        """Fungsi internal untuk membaca file .sql dan mengeksekusinya"""
        with self.engine.begin() as conn:
            with open(target_path, "r", encoding="utf-8") as file:
                sql_script = file.read()
            
            if sql_script.strip():
                conn.execute(text(sql_script))