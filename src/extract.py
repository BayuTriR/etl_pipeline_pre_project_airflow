import os
import logging
import requests
from abc import ABC, abstractmethod

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

class Extraction(ABC):
    def __init__(self, path: str, output_path: str):
        self.path = path
        self.path_data = output_path

    def checking_output_folder(self):
        if self.path_data:
            absolute_path = os.path.abspath(self.path_data)
            folder_path = os.path.dirname(self.path_data)
            if not os.path.exists(folder_path):
                logging.info(f"Folder '{folder_path}' tidak ditemukan. Membuat folder baru...")
                os.makedirs(folder_path, exist_ok=True)

    @abstractmethod
    def download_file(self):
        pass

class DataExtraction(Extraction):
    def __init__(self, path: str = None, output_path: str = None):
        super().__init__(path, output_path)

    def download_file(self):
        if not self.path or not self.path_data:
            raise ValueError("Path unduhan (URL) atau output_path belum dikonfigurasi.")
        
        self.checking_output_folder()
        
        if os.path.exists(self.path_data):
            logging.info(f"--> [SKIPPED] File sudah ada di lokal: {self.path_data}")
            return
        
        logging.info(f"Memulai unduhan dari: {self.path}")
        try:
            response = requests.get(self.path, stream=True, timeout=30)
            response.raise_for_status()
            
            with open(self.path_data, "wb") as f:
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)
            
            logging.info(f"File berhasil disimpan di: {self.path_data}")
            
        except requests.exceptions.RequestException as e:
            raise ConnectionError(f"Gagal mendownload file akibat masalah jaringan/URL: {e}")