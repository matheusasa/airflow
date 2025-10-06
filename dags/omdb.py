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
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 🔧 Carrega variáveis do .env
load_dotenv()

# Configurações GCP
PROJECT_ID = 'airflow-473821'
DATASET_ID = 'airflow_473821'
TABLE_NAME = 'dados_omdb'

# Token da API
TOKEN = os.getenv("OMDB_API")
URL = f"https://www.omdbapi.com/?t=harry+potter&apikey={TOKEN}"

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
    bigquery.SchemaField("Titulo", "STRING"),
    bigquery.SchemaField("Ano", "STRING"),
    bigquery.SchemaField("Diretor", "STRING"),
    bigquery.SchemaField("Nota", "FLOAT"),
]

# 🔹 Define o Asset representando a tabela do BigQuery
omdb_asset = Asset(
    name="dados_omdb",
    extra={
        "project": PROJECT_ID,
        "dataset": DATASET_ID,
        "table": TABLE_NAME,
        "description": "Dados Harry da API OMDB",
        "schema": [f"{f.name}:{f.field_type}" for f in schema]
    }
)

@task(queue='api_queue', priority_weight=10)
def getData():
    logging.info("🔹 Consultando API da OMDB...")
    response = requests.get(URL)
    res = response.json()
    if not res or 'Error' in res:
        raise ValueError("⚠️ Nenhum dado retornado da API.")
    logging.info("✅ Dados recebidos da API")
    return res  # OMDb retorna JSON do filme diretamente

@task(queue='spark_queue', priority_weight=8)
def processWithSpark(raw_data):
    logging.info("🔹 Iniciando processamento com PySpark...")

    spark = SparkSession.builder.appName('ETL_OMDB').getOrCreate()

    # Cria DataFrame PySpark
    df = spark.createDataFrame([raw_data])

    # Seleciona apenas as colunas que você quer
    df = df.select(
        col("Title").alias("Titulo"),
        col("Year").alias("Ano"),
        col("Director").alias("Diretor"),
        col("imdbRating").alias("Nota")
    )

    # Converte Nota para float, ignora valores inválidos
    from pyspark.sql.functions import when
    df = df.withColumn("Nota", when(col("Nota") != "N/A", col("Nota").cast("float")).otherwise(None))

    # Opcional: filtra linhas que não possuem informações essenciais
    df = df.filter(col("Titulo").isNotNull() & col("Ano").isNotNull())

    processed_data = [row.asDict() for row in df.collect()]
    logging.info("✅ Processamento Spark concluído")
    return processed_data[0]  # Retorna o primeiro e único registro


@task(queue='bq_queue', priority_weight=5, outlets=[omdb_asset])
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
    dag_id='omdb_spark_dag',
    start_date=datetime(2025, 10, 5, 9, 0),
    schedule='0 9 * * *',
    catchup=False,
    default_args=default_args,
    tags=["bigquery", "api", "omdb", "spark"]
)
def omdb_pipeline():
    data = getData()
    tratado = processWithSpark(data)
    saveToBigQuery(tratado)

omdb_dag = omdb_pipeline()
