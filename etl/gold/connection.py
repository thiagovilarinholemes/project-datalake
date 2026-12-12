import os
from pathlib import Path

from dotenv import load_dotenv
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery
from google.api_core.client_options import ClientOptions
from pyspark.sql import SparkSession


# Carrega o mesmo .env utilizado pelo projeto.
DIR_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(DIR_ROOT / ".env", override=True)

PROJECT_ID = os.getenv("GOOGLE_CLOUD_PROJECT")
BIGQUERY_EMULATOR_HOST = os.getenv("BIGQUERY_EMULATOR_HOST")
SOURCE_DATASET = os.getenv("BIGQUERY_SILVER_DATASET", "silver")
TARGET_DATASET = os.getenv("BIGQUERY_GOLD_DATASET", "gold")

JDBC_JAR = (DIR_ROOT / "jars" / "mysql-connector-j-8.4.0.jar").resolve()
if not JDBC_JAR.is_file():
    raise FileNotFoundError(
        f"Driver JDBC não encontrado: {JDBC_JAR}"
    )
    
def get_bigquery_client():
    """Cliente BigQuery apontando para o emulador LocalCloud."""
    return bigquery.Client(
        project=PROJECT_ID,
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(
            api_endpoint=BIGQUERY_EMULATOR_HOST
        )
    )

def get_spark_session():
    """Cria ou reutiliza a sessão Spark do projeto."""
    return (
        SparkSession.builder
        .appName("COVID-19 Gold Layer")
        .config("spark.jars", str(JDBC_JAR))
        .config("spark.driver.extraClassPath", str(JDBC_JAR))
        .getOrCreate()
    )

