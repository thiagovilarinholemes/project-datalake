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
BIGQUERY_BRONZE_DATASET = os.getenv("BIGQUERY_BRONZE_DATASET")

MYSQL_HOST = os.getenv("DB_HOST")
MYSQL_PORT = os.getenv("DB_PORT")
MYSQL_DATABASE = os.getenv("DB_NAME")
MYSQL_USER = os.getenv("DB_USER")
MYSQL_PASSWORD = os.getenv("DB_PASSWORD")

if not MYSQL_PASSWORD:
    raise ValueError("MYSQL_PASSWORD não configurada.")

JDBC_URL = (
    f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/"
    f"{MYSQL_DATABASE}?useSSL=false&allowPublicKeyRetrieval=true"
    "&serverTimezone=UTC"
)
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
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", str(JDBC_JAR))
        .config("spark.driver.extraClassPath", str(JDBC_JAR))
        .config("spark.executor.extraClassPath", str(JDBC_JAR))
        .getOrCreate()
    )
spark = get_spark_session()
def read_tables_mysql():
    print("\nConsultando tabelas do MySQL...")

    df_tables = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", "information_schema.tables")
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .load()
    )
    # Filtrar as tabelas do banco de dados
    tables = (
        df_tables
        .filter(df_tables.TABLE_SCHEMA == MYSQL_DATABASE)
        .filter(df_tables.TABLE_TYPE == "BASE TABLE")
        .select("TABLE_NAME")
        .collect()
    )

    # Filtrar os nomes das tabelas 
    table_names = [
        row["TABLE_NAME"] 
        for row in tables
    ]
    return table_names
def spark_read_mysql(JDBC_URL, TABLE_NAME, MYSQL_PASSWORD):
    return (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", TABLE_NAME)
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .option("fetchsize", "1000")
        .load()
    )