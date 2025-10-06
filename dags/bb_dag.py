import requests
import json
import logging
import os
from google.cloud import bigquery
from google.oauth2 import service_account
from dotenv import load_dotenv
from airflow.models import Variable
from airflow.sdk import Asset, dag, task
from datetime import datetime, timedelta

# 🔧 Carrega variáveis do .env
load_dotenv()

# Configurações GCP
PROJECT_ID = 'airflow-473821'
DATASET_ID = 'airflow_473821'
TABLE_NAME = 'dados_bancobrasil'

# Token da API
TOKEN = os.getenv("BRAPI_TOKEN")
URL = f"https://brapi.dev/api/quote/BBAS3?token={TOKEN}"

# Configurações Airflow
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Credenciais GCP via Airflow Variable
sa_json = Variable.get("GCP_SA_KEY")
sa_info = json.loads(sa_json)
credentials = service_account.Credentials.from_service_account_info(sa_info)
client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

# Schema da tabela
schema = [
    bigquery.SchemaField("currency", "STRING"),
    bigquery.SchemaField("earningsPerShare", "FLOAT"),
    bigquery.SchemaField("fiftyTwoWeekHigh", "FLOAT"),
    bigquery.SchemaField("fiftyTwoWeekLow", "FLOAT"),
    bigquery.SchemaField("fiftyTwoWeekRange", "STRING"),
    bigquery.SchemaField("logourl", "STRING"),
    bigquery.SchemaField("longName", "STRING"),
    bigquery.SchemaField("marketCap", "INT64"),
    bigquery.SchemaField("priceEarnings", "FLOAT"),
    bigquery.SchemaField("regularMarketChange", "FLOAT"),
    bigquery.SchemaField("regularMarketChangePercent", "FLOAT"),
    bigquery.SchemaField("regularMarketDayHigh", "FLOAT"),
    bigquery.SchemaField("regularMarketDayLow", "FLOAT"),
    bigquery.SchemaField("regularMarketDayRange", "STRING"),
    bigquery.SchemaField("regularMarketOpen", "FLOAT"),
    bigquery.SchemaField("regularMarketPreviousClose", "FLOAT"),
    bigquery.SchemaField("regularMarketPrice", "FLOAT"),
    bigquery.SchemaField("regularMarketTime", "TIMESTAMP"),
    bigquery.SchemaField("regularMarketVolume", "INT64"),
    bigquery.SchemaField("shortName", "STRING"),
    bigquery.SchemaField("symbol", "STRING"),
]

# 🔹 Define o Asset representando a tabela do BigQuery
bancobrasil_asset = Asset(
    name="dados_bancobrasil",
    extra={
        "project": PROJECT_ID,
        "dataset": DATASET_ID,
        "table": TABLE_NAME,
        "description": "Dados bancobrasil da API BRAPI",
        "schema": [f"{f.name}:{f.field_type}" for f in schema]
    }
)

@task(queue='api_queue', priority_weight=10)
def getData():
    logging.info("🔹 Consultando API da bancobrasil...")
    response = requests.get(URL)
    res = response.json()
    if 'results' not in res or len(res['results']) == 0:
        raise ValueError("⚠️ Nenhum dado retornado da API.")
    logging.info("✅ Dados recebidos da API")
    return res['results'][0]

@task(queue='bq_queue', priority_weight=5, outlets=[bancobrasil_asset])
def saveToBigQuery(data):
    dataset_ref = client.dataset(DATASET_ID)
    table_ref = dataset_ref.table(TABLE_NAME)

    # Cria dataset se não existir
    try:
        client.get_dataset(dataset_ref)
        logging.info(f"✅ Dataset {DATASET_ID} já existe.")
    except Exception:
        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = "US"
        client.create_dataset(dataset)
        logging.info(f"✅ Dataset {DATASET_ID} criado.")

    # Cria tabela se não existir
    try:
        client.get_table(table_ref)
        logging.info(f"✅ Tabela {TABLE_NAME} já existe.")
    except Exception:
        table = bigquery.Table(table_ref, schema=schema)
        client.create_table(table)
        logging.info(f"✅ Tabela {TABLE_NAME} criada.")

    # Insere o dado
    errors = client.insert_rows_json(table_ref, [data])
    if errors:
        logging.error(f"⚠️ Erros ao inserir dados: {errors}")
    else:
        logging.info("✅ Dado inserido com sucesso no BigQuery!")

# DAG principal
@dag(
    dag_id='bancobrasil_dag',
    start_date=datetime(2025, 10, 4, 9, 0),
    schedule='0 9 * * *',
    catchup=False,
    default_args=default_args,
    tags=["bigquery", "api", "bancobrasil"]
)
def bancobrasil_pipeline():
    data = getData()
    saveToBigQuery(data)

bancobrasil_dag = bancobrasil_pipeline()