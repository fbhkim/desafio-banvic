from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd
from sqlalchemy import create_engine
import os

default_args = {
    'owner': 'Felipe Kim', 
    'depends_on_past': False,
    'start_date': datetime(2025, 9, 5),  
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'banvic_etl',
    default_args=default_args,
    description='Pipeline ETL para Banco Vitoria (Extração CSV/SQL, Carregamento Warehouse)',
    schedule_interval='35 4 * * *',  # Diariamente às 04:35 AM
    catchup=False,
)

def extrair_csv(**kwargs):
    
    execution_date = kwargs['execution_date'].strftime('%Y-%m-%d')
    pasta = f'/data/{execution_date}/csv'
    os.makedirs(pasta, exist_ok=True)  
    arquivo = f'{pasta}/transacoes.csv'
    if not os.path.exists(arquivo):  
        df = pd.read_csv('/transacoes.csv')  
        df.to_csv(arquivo, index=False)
        print(f'CSV extraído com sucesso para {arquivo}')
    else:
        print(f'Arquivo {arquivo} já existe - pulando extração (idempotente)')

def extrair_sql(**kwargs):
    execution_date = kwargs['execution_date'].strftime('%Y-%m-%d')
    pasta = f'/data/{execution_date}/sql'
    os.makedirs(pasta, exist_ok=True)
    
    engine = create_engine('postgresql+psycopg2://data_engineer:v3rysecur&pas5w0rd@db_fonte:5432/banvic')
    tabelas = [
        'agencias',
        'clientes',
        'colaborador_agencia',
        'colaboradores',
        'contas',
        'propostas_credito'
    ]  
    for tabela in tabelas:
        arquivo = f'{pasta}/{tabela}.csv'
        if not os.path.exists(arquivo):  
            df = pd.read_sql(f'SELECT * FROM public.{tabela}', engine)
            df.to_csv(arquivo, index=False)
            print(f'Tabela {tabela} extraída para {arquivo}')
        else:
            print(f'Arquivo {arquivo} já existe - pulando')

def carregar_warehouse(**kwargs):
    execution_date = kwargs['execution_date'].strftime('%Y-%m-%d')
    
    engine = create_engine('postgresql+psycopg2://data_engineer:v3rysecur&pas5w0rd@db_warehouse:5432/warehouse')
    
    
    arquivo_trans = f'/data/{execution_date}/csv/transacoes.csv'
    if os.path.exists(arquivo_trans):
        df_trans = pd.read_csv(arquivo_trans)
        df_trans.to_sql('transacoes', engine, if_exists='append', index=False, schema='public')
        print('Transacoes carregadas no warehouse (append para idempotência)')
    
    
    pasta_sql = f'/data/{execution_date}/sql'
    if os.path.exists(pasta_sql):
        for arquivo in os.listdir(pasta_sql):
            if arquivo.endswith('.csv'):
                tabela = arquivo.replace('.csv', '')
                df = pd.read_csv(os.path.join(pasta_sql, arquivo))
                df.to_sql(tabela, engine, if_exists='append', index=False, schema='public')
                print(f'Tabela {tabela} carregada no warehouse (append)')


task_extrair_csv = PythonOperator(
    task_id='extrair_csv',
    python_callable=extrair_csv,
    provide_context=True,
    dag=dag,
)

task_extrair_sql = PythonOperator(
    task_id='extrair_sql',
    python_callable=extrair_sql,
    provide_context=True,
    dag=dag,
)

task_carregar = PythonOperator(
    task_id='carregar_warehouse',
    python_callable=carregar_warehouse,
    provide_context=True,
    dag=dag,
)


[task_extrair_csv, task_extrair_sql] >> task_carregar