import logging
from abc import ABC, abstractmethod
from sqlalchemy import text

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

class Transformer(ABC):
    def __init__(self, engine):
        self.engine = engine

    @abstractmethod
    def transform(self, sql_script_path: str):
        pass

class SilverTransformer(Transformer):
    def __init__(self, engine):
        super().__init__(engine)

    def transform(self, sql_script_path: str):
        """Membaca file SQL transformasi dan mengeksekusinya di Postgres"""
        logging.info(f"Memulai proses transformasi ke lapisan Silver menggunakan: {sql_script_path}")
        
        try:
            with self.engine.begin() as conn:
                with open(sql_script_path, "r", encoding="utf-8") as file:
                    sql_script = file.read()
                
                if sql_script.strip():
                    conn.execute(text(sql_script))
                    logging.info("[TRANSFORM SUCCESS] Data sukses ditransformasikan ke tabel Silver.")
                else:
                    logging.warning(f"File SQL {sql_script_path} kosong. Tidak ada transformasi yang dijalankan.")
                    
        except Exception as e:
            logging.error(f"Terjadi kesalahan saat transformasi Silver: {e}")
            raise e