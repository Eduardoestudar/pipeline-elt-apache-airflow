from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pandas as pd

def extract_customers():
    # Conecta no source_db (Porta 5433 no seu Docker)
    src_hook = PostgresHook(postgres_conn_id='postgres_source')
    df = src_hook.get_pandas_df("SELECT * FROM customers")
    df.to_csv('/tmp/customers_extract.csv', index=False)
    print("Extração concluída com sucesso!")

def load_customers_to_target():
    # Lê o arquivo local
    df = pd.read_csv('/tmp/customers_extract.csv')
    # Conecta no target_db (Porta 5434 no seu Docker)
    tgt_hook = PostgresHook(postgres_conn_id='postgres_target')
    
    # Insere os dados no banco de destino
    engine = tgt_hook.get_sqlalchemy_engine()
    df.to_sql('customers', engine, if_exists='replace', index=False)
    print("Carga concluída com sucesso!")

with DAG(
    'desafio_fundamentos_de',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    task_extract = PythonOperator(
        task_id='extract_customers',
        python_callable=extract_customers
    )

    task_load = PythonOperator(
        task_id='load_customers_to_target',
        python_callable=load_customers_to_target
    )

    task_extract >> task_load