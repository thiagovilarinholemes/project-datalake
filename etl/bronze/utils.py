
import os
import re
import unicodedata
from pathlib import Path

from dotenv import load_dotenv
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery
from google.api_core.client_options import ClientOptions
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# =====================================================
# CONFIGURAÇÃO DOS DIRETÓRIOS
# =====================================================

DIR_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(DIR_ROOT / ".env", override=True)


# =====================================================
# CONFIGURAÇÕES BIGQUERY
# =====================================================

PROJECT_ID = os.getenv("GOOGLE_CLOUD_PROJECT")
BIGQUERY_EMULATOR_HOST = os.getenv("BIGQUERY_EMULATOR_HOST")
BIGQUERY_BRONZE_DATASET = os.getenv("BIGQUERY_BRONZE_DATASET")


# =====================================================
# CONFIGURAÇÕES MYSQL
# =====================================================

MYSQL_HOST = os.getenv("DB_HOST")
MYSQL_PORT = os.getenv("DB_PORT")
MYSQL_DATABASE = os.getenv("DB_NAME")
MYSQL_USER = os.getenv("DB_USER")
MYSQL_PASSWORD = os.getenv("DB_PASSWORD")


# =====================================================
# VALIDAÇÃO DAS CONFIGURAÇÕES
# =====================================================

required_variables = {
    "GOOGLE_CLOUD_PROJECT": PROJECT_ID,
    "BIGQUERY_EMULATOR_HOST": BIGQUERY_EMULATOR_HOST,
    "BIGQUERY_BRONZE_DATASET": BIGQUERY_BRONZE_DATASET,
    "DB_HOST": MYSQL_HOST,
    "DB_PORT": MYSQL_PORT,
    "DB_NAME": MYSQL_DATABASE,
    "DB_USER": MYSQL_USER,
    "DB_PASSWORD": MYSQL_PASSWORD,
}

missing_variables = [
    name
    for name, value in required_variables.items()
    if not value
]

if missing_variables:
    raise ValueError(
        "Variáveis não configuradas no .env: "
        + ", ".join(missing_variables)
    )


# =====================================================
# CONFIGURAÇÃO JDBC MYSQL
# =====================================================

JDBC_URL = (
    f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/"
    f"{MYSQL_DATABASE}"
    "?useSSL=false"
    "&allowPublicKeyRetrieval=true"
    "&serverTimezone=UTC"
)

JDBC_JAR = (
    DIR_ROOT / "jars" / "mysql-connector-j-8.4.0.jar"
).resolve()

if not JDBC_JAR.is_file():
    raise FileNotFoundError(
        f"Driver JDBC não encontrado: {JDBC_JAR}"
    )


# =====================================================
# NORMALIZAÇÃO DOS NOMES DAS COLUNAS
# =====================================================

def normalize_column_name(column_name):
    """
    Padroniza nomes de colunas para utilização no BigQuery.
    """

    column_name = str(column_name).strip()

    column_name = unicodedata.normalize(
        "NFKD", column_name
    ).encode("ascii", "ignore").decode("ascii")

    column_name = re.sub(
        r"[^a-zA-Z0-9_]", "_", column_name
    )

    column_name = re.sub(
        r"_+", "_", column_name
    )

    column_name = column_name.strip("_")

    if not column_name:
        raise ValueError(
            f"Nome de coluna inválido: {column_name!r}"
        )

    if column_name[0].isdigit():
        column_name = f"col_{column_name}"

    return column_name.lower()


def normalize_columns(columns):
    """
    Normaliza uma lista de nomes e verifica duplicidades.
    """

    normalized = [
        normalize_column_name(column)
        for column in columns
    ]

    if len(normalized) != len(set(normalized)):
        raise ValueError(
            f"Existem colunas duplicadas após a normalização: "
            f"{normalized}"
        )

    return normalized


# =====================================================
# CLIENTE BIGQUERY EMULATOR
# =====================================================

def get_bigquery_client():
    """
    Cria cliente BigQuery apontando para o LocalCloud.
    """

    return bigquery.Client(
        project=PROJECT_ID,
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(
            api_endpoint=BIGQUERY_EMULATOR_HOST
        )
    )


# =====================================================
# SESSÃO SPARK
# =====================================================

def get_spark_session():
    """
    Cria ou reutiliza a sessão Spark do projeto.
    """

    spark = (
        SparkSession.builder
        .appName("COVID-19 Gold Layer")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", str(JDBC_JAR))
        .config("spark.driver.extraClassPath", str(JDBC_JAR))
        .config("spark.executor.extraClassPath", str(JDBC_JAR))
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


spark = get_spark_session()


# =====================================================
# CONSULTAR TABELAS DO MYSQL
# =====================================================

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

    tables = (
        df_tables
        .filter(col("TABLE_SCHEMA") == MYSQL_DATABASE)
        .filter(col("TABLE_TYPE") == "BASE TABLE")
        .select("TABLE_NAME")
        .orderBy("TABLE_NAME")
        .collect()
    )

    table_names = [
        row["TABLE_NAME"]
        for row in tables
    ]

    print(f"Tabelas encontradas: {len(table_names)}")

    return table_names


# =====================================================
# LER TABELA MYSQL COM PYSPARK
# =====================================================

def spark_read_mysql(table_name):

    if not re.fullmatch(r"[A-Za-z0-9_]+", table_name):
        raise ValueError(
            f"Nome de tabela inválido: {table_name}"
        )

    df = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", table_name)
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .option("fetchsize", "1000")
        .load()
    )

    return df
