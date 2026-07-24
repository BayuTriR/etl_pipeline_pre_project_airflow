# Automated Taxi Data Pipeline (Medallion Architecture) with Apache Airflow & Docker Compose

Proyek ini adalah sebuah pipeline data berbasis Apache Airflow dan database relasional yang dirancang dengan arsitektur **Medallion (Bronze, Silver, Gold)**. Proyek ini mengotomatisasi proses ekstraksi data taksi, pembersihan, transformasi, validasi kualitas data (*Quality Check*), hingga penyajian data mart siap analisis, yang diintegrasikan menggunakan **Apache Airflow**, **PostgreSQL**, **Python**, dan **Docker Compose**.

Proyek ini telah dikontainerisasi penuh untuk memastikan seluruh tahapan orkestrasi pipeline dan eksekusi skrip ETL dapat berjalan secara konsisten di lingkungan (*environment*) mana saja tanpa kendala dependensi lokal.

## Daftar Isi
- [Fitur Utama](#fitur-utama)
- [Struktur Proyek](#struktur-proyek)
- [Teknologi & Dependensi](#teknologi--dependensi)
- [Prasyarat Sistem](#prasyarat-sistem)
- [Cara Penggunaan (Airflow & Docker)](#cara-penggunaan-airflow--docker)
- [Detail Alur Kerja Medallion Pipeline](#detail-alur-kerja-medallion-pipeline)

## Fitur Utama
* **Kontainerisasi Infrastruktur Penuh:** Menggunakan Docker Compose untuk menyediakan instans Apache Airflow dan PostgreSQL yang siap pakai secara instan tanpa instalasi manual di OS lokal.
* **Orkestrasi Otomatis dengan Apache Airflow:** Mengatur alur kerja DAG secara modular untuk mengontrol urutan eksekusi task mulai dari ingesti data, transformasi SQL, hingga validasi kualitas data.
* **Pemisahan Lapisan Data Terstruktur (Medallion Architecture):** 
  * **Bronze:** Menampung data mentah (*raw load*) dari dataset taksi.
  * **Silver:** Melakukan transformasi, penyeragaman kolom ke format *snake_case*, pembersihan kualitas data, serta pemisahan data anomali ke tabel audit (`data_quality_issues`).
  * **Gold:** Menyusun data ke dalam bentuk tabel data mart teragregasi (`daily_trip_summary`, `zone_performance_summary`, dll.) yang siap dikonsumsi untuk kebutuhan bisnis.
* **Automated Data Quality Gate:** Dilengkapi dengan mekanisme *Quality Check* berbasis Python untuk memastikan aturan integritas data terpenuhi sebelum pipeline dilanjutkan ke tahap berikutnya.

## Struktur Proyek
```text
PROJECT_ROOT/
├── dags/                               # Direktori utama konfigurasi Airflow DAG
│   └── taxi_pipeline_dag.py            # Berkas utama orkestrasi alur kerja pipeline
├── logs/                               # Berkas catatan automasi task pipeline (Log files)
├── sql/                                # Kumpulan skrip transformasi SQL berurutan
│   ├── 01_schema.sql                   # Pembuatan skema awal database
│   ├── 02_bronze_load.sql              # Pengisian data mentah ke Bronze layer
│   ├── 03_silver_transform.sql         # Skrip transformasi & cleansing ke Silver layer
│   └── 04_gold_mart.sql                # Pembuatan Data Mart untuk analisis bisnis (Gold layer)
├── src/                                # Modul logika kode Python utama
│   ├── database.py                     # Pengaturan koneksi dan sesi ke database PostgreSQL
│   ├── load_to_db.py                   # Logika eksekusi data loading ke Bronze layer
│   ├── transform.py                    # Eksekutor skrip SQL transformasi Silver/Gold
│   └── quality_check.py                # Modul validasi aturan kualitas data
├── .env                                # Template konfigurasi variabel lingkungan
├── .dockerignore                       # Daftar berkas/folder yang diabaikan oleh Docker
├── .gitignore                          # Daftar berkas/folder yang diabaikan oleh Git
├── docker-compose.yaml                 # Orkestrasi kontainer Airflow & PostgreSQL
├── Dockerfile                          # Cetakan dasar untuk kustomisasi image Airflow
├── requirements.txt                    # Kebutuhan library Python (e.g., psycopg2, pandas, SQLAlchemy)
└── README.md                           # Dokumentasi proyek

## Teknologi & Dependensi
Core Runtime & Driver: Python 3.11, PostgreSQL 
Orchestration & Infrastructure: Apache Airflow, Docker, Docker Compose 
Database Connector: SQLAlchemy, Psycopg2-binary 

## Prasyarat Sistem
Sebelum menjalankan proyek ini, pastikan komputer Anda sudah terinstal: 
Docker Desktop (Termasuk Docker Compose) 
Git (Opsional untuk klon repositori) 

## Cara Penggunaan (Docker & Python)
1. Klon Repositori Ini
    ```bash
    git clone <url_repository_anda>
    cd <nama_folder_proyek>
2. Menyiapkan File .env
    ```bash
    cp .env .env
3. Jalankan Menggunakan Docker Compose  
    ```bash
    docker compose up --build -d
3. Akses Airflow Web UI  
    Buka browser dan akses: http://localhost:8080 
    Login menggunakan kredensial default Airflow (airflow / airflow).
4. Memeriksa Hasil Output
    Airflow UI: Aktifkan DAG taxi_pipeline_etl dan jalankan (Trigger DAG), lalu pastikan seluruh task menunjukkan status hijau (Success). 
    Database PostgreSQL: Periksa tabel pada skema silver dan gold melalui klien database (seperti DBeaver atau pgAdmin) untuk melihat hasil transformasi data. 

## Detail Alur Kerja Medallion Pipeline
1. Inisialisasi & Skema (01_schema.sql)  
    Membangun pondasi skema database (Bronze, Silver, Gold) serta batasan tabel yang diperlukan.
2. Tahap Bronze (02_bronze_load.sql)  
    Melakukan ekstraksi data awal dan memuat data mentah ke dalam tabel penampungan tanpa manipulasi struktur.
3. Tahap Silver (03_silver_transform.sql)  
    Mengubah nama kolom secara dinamis menjadi huruf kecil dengan pemisah garis bawah (snake_case). Melakukan operasi pembersihan (cleansing), menangani nilai kosong (handling nulls), serta memisahkan data anomali ke tabel audit.
4. Tahap Gold & Analytical Views (04_gold_mart, 05_views)  
    Menjalankan validasi otomatis via Python untuk memastikan integritas data sudah bersih dari nilai negatif atau anomali durasi.
5. Business Query & Reporting (01_business_questions.sql)  
    Menyusun data hasil transformasi ke dalam format Data Mart teragregasi (seperti ringkasan harian, performa zona, dan pola pembayaran) yang optimal untuk kebutuhan analisis bisnis.