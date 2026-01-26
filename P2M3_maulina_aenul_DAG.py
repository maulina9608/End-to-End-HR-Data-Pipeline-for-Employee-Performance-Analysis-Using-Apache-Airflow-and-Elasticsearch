import datetime as dt
from datetime import timedelta

from airflow import DAG
from airflow.operators.python_operator import PythonOperator

from elasticsearch import Elasticsearch

import psycopg2 as db 
import pandas as pd

# function untuk ambil data dari prostgresql
def fetch_postgree():
    conn = db.connect(
        database='postgres',
        user='airflow',
        password='airflow',
        host='postgres',
        port='5432')
    data = pd.read_sql('SELECT * FROM "table_m3"', conn)
    conn.close()
    
# save as csv
    data.to_csv('/opt/airflow/dags/P2M3_maulina_aenul_data_raw.csv')

# function untuk read csv dan cleaning
def clean_data():
    '''Fungsi untuk membersihkan data raw yang diambil dari PostgreSQL
    meliputi:
    1. hapus duplicate
    2. me-lowercase setiap nama kolom
    3. me-replace spasi menjadi _
    4. menghapus missing value pada kolom mandatory'''
    df = pd.read_csv('/opt/airflow/dags/P2M3_maulina_aenul_data_raw.csv')
    df = df.drop_duplicates()
    df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_')
    # mengecek missing value
    mandatory_cols = [
        'employee_name',
        'emp_id',
        'dept_id',
        'position',
        'manager_name'
    ]
    before_rows = len(df)
    df = df.dropna(subset=mandatory_cols)
    after_rows = len(df)

    dropped_rows = before_rows - after_rows

    print(f"Dropped {dropped_rows} rows due to missing mandatory values")
    print("Missing values in non-mandatory columns are allowed")
    # simpan data bersih
    df.to_csv('/opt/airflow/dags/P2M3_maulina_aenul_data_clean.csv')

def load_elastic():
    es = Elasticsearch("http://elasticsearch:9200")
    df_clean = pd.read_csv('/opt/airflow/dags/P2M3_maulina_aenul_data_clean.csv')
    for i, r in df_clean.iterrows():
        doc = r.to_json()
        res = es.index(index = "milestone_3", body = doc)
        print(res)

default_args = {
    'owner': 'ida',
    'start_date': dt.datetime(2026, 1, 23),
    'retries': 1, # mencoba 2 kali, kalau gagal tidak akan dicoba lagi
    'retry_delay': dt.timedelta(seconds=5),
}

with DAG('milestone_3',
         default_args=default_args,
         schedule_interval='10,20,30 9 * * 6',
         catchup = True # tidak memperdulikan yang sebelumnya
         ) as dag:
    
    fetchPpostgree = PythonOperator(task_id='fetch_postgree_data',
                                 python_callable=fetch_postgree)
    cleanData = PythonOperator(task_id='clean_data', 
                                 python_callable=clean_data)
    elasticPost = PythonOperator(task_id = 'load_clean_toelastic',
                                 python_callable=load_elastic)

fetchPpostgree >> cleanData >> elasticPost # dependsi, cara lihatnya di graph

# jara jalanin, trigger dag, kalau hijau sudah berjalan
# untuk melihat cron bisa buka <https://crontab.guru/>

