from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pandas as pd

# Função para extrair de um banco e carregar no outro
def transfer_customers_data():
    # Hook para o banco de ORIGEM (5433)
    src_hook = PostgresHook(postgres_conn_id='postgres_source')
    # Hook para o banco de DESTINO (5434)
    tgt_hook = PostgresHook(postgres_conn_id='postgres_target')
    
    # 1. Extração
    df = src_hook.get_pandas_df(sql="SELECT * FROM customers;")
    
    # 2. Carga (o parâmetro 'if_exists' garante que a tabela seja criada se não existir)
    engine = tgt_hook.get_sqlalchemy_engine()
    df.to_sql('customers', engine, if_exists='replace', index=False)
    print("Transferência de dados concluída!")

with DAG(
    'meu_desafio_lighthouse',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    transfer_task = PythonOperator(
        task_id='transferir_tabela_customers',
        python_callable=transfer_customers_data
    )