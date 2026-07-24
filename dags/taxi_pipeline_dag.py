import sys
import os
from datetime import datetime, timedelta

sys.path.append('/opt/airflow')

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import create_engine

# Import scripts pendukung modular kamu
from src.extract import DataExtraction
from src.load_to_postgres import BronzeLoader
from src.transform import SilverTransformer
from src.quality_check import QualityCheck

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 0, # Fail-fast sesuai panduan QC (jika gagal langsung stop)
    'retry_delay': timedelta(minutes=5),
}

# Definisi Path
URL_TAXI_ZONE = os.environ.get("DATA_URL_ZONE", "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv")
URL_YELLOW_TRIP = os.environ.get("DATA_URL_TRIP", "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet")

PATH_LOCAL_RAW_PARQUET = "/opt/airflow/data_lake/raw/yellow_tripdata_2024-01.parquet"
PATH_LOCAL_RAW_CSV = "/opt/airflow/data_lake/raw/taxi_zone_lookup.csv"
REQUIRED_COLS = ['VendorID', 'tpep_pickup_datetime', 'tpep_dropoff_datetime', 'trip_distance', 'total_amount']

# --- Wrapper functions untuk PythonOperator ---
def run_extraction(**kwargs):
    # 1. Download Parquet Trip Data
    extractor_parquet = DataExtraction(path=URL_YELLOW_TRIP, output_path=PATH_LOCAL_RAW_PARQUET)
    extractor_parquet.download_file()
    
    # 2. Download CSV Taxi Zone Lookup (TAMBAHKAN INI!)
    extractor_csv = DataExtraction(path=URL_TAXI_ZONE, output_path=PATH_LOCAL_RAW_CSV)
    extractor_csv.download_file()

def run_qc_raw(**kwargs):
    qc = QualityCheck()
    qc.check_raw_file(file_path=PATH_LOCAL_RAW_PARQUET, required_cols=REQUIRED_COLS)

def run_load_bronze_parquet(**kwargs):
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    db_uri = pg_hook.get_uri()
    engine = create_engine(db_uri)
    path_parquet = "/opt/airflow/data_lake/raw/yellow_tripdata_2024-01.parquet"
    loader = BronzeLoader(engine=engine, path_data=path_parquet)
    loader.loadParquet(table_name="raw_taxi_trips", schema="bronze")

def run_load_bronze_csv(**kwargs):
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    engine = create_engine(pg_hook.get_uri())
    loader = BronzeLoader(engine=engine)
    loader.loadCSV(
        sql_script_path="/opt/airflow/sql/02_bronze_tables.sql",
        table_name="raw_taxi_zones", 
        schema="bronze"
    )

def run_qc_bronze(**kwargs):
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    qc = QualityCheck(engine=pg_hook.get_sqlalchemy_engine())
    qc.check_bronze_table(schema="bronze", table_name="raw_taxi_trips")

def run_silver_transform(**kwargs):
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    transformer = SilverTransformer(engine=pg_hook.get_sqlalchemy_engine())
    transformer.transform(sql_script_path="sql/03_silver_transform.sql")

def run_qc_silver(**kwargs):
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    qc = QualityCheck(engine=pg_hook.get_sqlalchemy_engine())
    qc.check_silver_quality(
        schema="silver", 
        table_name="taxi_trips_cleaned", 
        date_col="tpep_pickup_datetime", 
        amount_col="total_amount", 
        distance_col="trip_distance"
    )

def run_qc_gold(**kwargs):
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    qc = QualityCheck(engine=pg_hook.get_sqlalchemy_engine())
    qc.check_gold_output(schema="gold", table_name="daily_trip_summary")
    qc.check_gold_output(schema="gold", table_name="zone_performance_summary")
    qc.check_gold_output(schema="gold", table_name="hourly_demand_summary")
    qc.check_gold_output(schema="gold", table_name="payment_behavior_summary")

with DAG(
    dag_id='taxi_pipeline_etl',
    default_args=default_args,
    description='Pipeline ETL',
    schedule_interval='@monthly',
    template_searchpath=['/opt/airflow'],
    catchup=False
) as dag:

    # 1. EXTRACT DATA
    extract_data = PythonOperator(
        task_id='extract_taxi_data',
        python_callable=run_extraction
    )

    # [QC] CHECK RAW FILE
    check_raw_file = PythonOperator(
        task_id='check_raw_file',
        python_callable=run_qc_raw
    )

    # 2. RUN SCHEMA DDL
    init_schema = PostgresOperator(
        task_id='initialize_schema',
        postgres_conn_id='postgres_default',
        sql='sql/01_schema.sql'
    )

    # 3. LOAD CSV TASK
    load_csv_data = PythonOperator(
        task_id='load_csv_zones_to_bronze',
        python_callable=run_load_bronze_csv
    )

    # 4. LOAD PARQUET TASK
    load_parquet_data = PythonOperator(
        task_id='load_parquet_trips_to_bronze',
        python_callable=run_load_bronze_parquet
    )

    # [QC] CHECK BRONZE TABLE
    check_bronze_table = PythonOperator(
        task_id='check_bronze_table',
        python_callable=run_qc_bronze
    )

    # 5. TRANSFORM TO SILVER
    transform_to_silver = PythonOperator(
        task_id='transform_to_silver_idempotent',
        python_callable=run_silver_transform
    )

    # [QC] CHECK SILVER QUALITY
    check_silver_quality = PythonOperator(
        task_id='check_silver_quality',
        python_callable=run_qc_silver
    )

    # 6. BUILD GOLD MART
    build_gold_mart = PostgresOperator(
        task_id='build_gold_mart_idempotent',
        postgres_conn_id='postgres_default',
        sql='sql/04_gold_mart.sql'
    )

    # [QC] CHECK GOLD OUTPUT
    check_gold_output = PythonOperator(
        task_id='check_gold_output',
        python_callable=run_qc_gold
    )

    extract_data >> check_raw_file
    check_raw_file >> init_schema
    init_schema >> load_parquet_data >> load_csv_data >> check_bronze_table
    check_bronze_table >> transform_to_silver
    transform_to_silver >> check_silver_quality
    check_silver_quality >> build_gold_mart
    build_gold_mart >> check_gold_output