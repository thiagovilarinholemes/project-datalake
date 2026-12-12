import os
from pathlib import Path
import math
import base64

from datetime import datetime, date, timezone
from decimal import Decimal

from dotenv import load_dotenv
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery
from google.api_core.client_options import ClientOptions
from pyspark.sql import SparkSession

from pyspark.sql.functions import col, sum as spark_sum, when, trim, count
from pyspark.sql.types import (
    StringType, IntegerType, LongType, ShortType, ByteType, FloatType, DoubleType, BinaryType, ArrayType, 
    BooleanType, DecimalType, DateType, TimestampType, StructType, MapType, NullType, StructField
)

# Carrega o mesmo .env utilizado pelo projeto.
DIR_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(DIR_ROOT / ".env", override=True)

PROJECT_ID = os.getenv("GOOGLE_CLOUD_PROJECT")
BIGQUERY_EMULATOR_HOST = os.getenv("BIGQUERY_EMULATOR_HOST")
BIGQUERY_BRONZE_DATASET = os.getenv("BIGQUERY_BRONZE_DATASET")
EMULATOR_HOST = os.getenv("BIGQUERY_EMULATOR_HOST")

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

#=========== CLIENTE BIGQUERY ===========
def get_bigquery_client():
    """Cliente BigQuery apontando para o emulador LocalCloud."""
    return bigquery.Client(
        project=PROJECT_ID,
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(
            api_endpoint=BIGQUERY_EMULATOR_HOST
        )
    )

#=========== CRIANDO SESSÃO SPARK ===========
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

#=========== CARREGANDO AS TABELAS DO MYSQL ===========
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

def convert_type(field):

    types = {
        "STRING": StringType(),
        "INTEGER": LongType(),
        "INT64": LongType(),
        "FLOAT": FloatType(),
        "FLOAT64": FloatType(),
        "BOOLEAN": BooleanType(),
        "BOOL": BooleanType(),
        "DATE": DateType(),
        "TIMESTAMP": TimestampType(),
        "NUMERIC": DecimalType(38, 9),
        "BIGNUMERIC": DecimalType(38, 9),
    }

    data_type = types.get(
        field.field_type.upper(),
        StringType()
    )

    if field.field_type.upper() == "RECORD":
        data_type = StructType([
            StructField(
                child.name,
                convert_type(child),
                True
            )
            for child in field.fields
        ])

    if field.mode == "REPEATED":
        data_type = ArrayType(data_type)

    return data_type

def convert_value(value):

    if value is None:
        return None

    if isinstance(value, Decimal):
        return str(value)

    if isinstance(value, datetime):

        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)

        return value.isoformat()

    if isinstance(value, date):
        return value.isoformat()

    if isinstance(value, bytes):
        return base64.b64encode(value).decode("utf-8")

    if isinstance(value, float):

        if math.isnan(value) or math.isinf(value):
            return None

        return value

    if isinstance(value, dict):
        return {
            key: convert_value(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [
            convert_value(item)
            for item in value
        ]

    return value

def create_spark_schema(bq_schema):

    return StructType([
        StructField(
            field.name,
            convert_type(field),
            True
        )
        for field in bq_schema
    ])

client = get_bigquery_client()
def read_tables_dataframe():

    table_names = list_tables()
    dataframes = []

    for table_name in table_names:

        print("\n" + "=" * 40)
        print(f"Lendo tabela: {table_name}")
        print("=" * 40)

        table_id = f"{PROJECT_ID}.{BIGQUERY_BRONZE_DATASET}.{table_name}"

        # Captura o schema da tabela
        bq_table = client.get_table(table_id)
        spark_schema = create_spark_schema(bq_table.schema)

        # Consulta os registros
        sql = f"""
            SELECT *
            FROM `{table_id}`
        """

        query_job = client.query(sql)

        # Carrega os registros
        rows = [
            dict(row.items())
            for row in query_job.result()
        ]

        # Cria o DataFrame PySpark
        df = spark.createDataFrame(
            rows,
            schema=spark_schema
        )

        print(f"Total de registros: {df.count()}")

        dataframes.append((table_name, df))

    return dataframes

def list_tables():
    dataset_id = f"{PROJECT_ID}.{BIGQUERY_BRONZE_DATASET}"

    tables = client.list_tables(dataset_id)

    table_names = [
        table.table_id
        for table in tables
    ]
    return table_names

def record_verification():

    dataframes = read_tables_dataframe()
    dataframes_processados = []

    for table_name, df in dataframes:

        print("\n" + "=" * 40)
        print(f"VERIFICANDO: {table_name}")
        print("=" * 40)

        # Conta valores nulos e vazios por coluna
        df_null = df.select([
            spark_sum(
                when(
                    col(column_name).isNull() |
                    (trim(col(column_name).cast("string")) == ""),
                    1
                ).otherwise(0)
            ).alias(column_name)

            for column_name in df.columns
        ])

        # Soma os valores nulos
        resultado = df_null.first()

        sum_null = sum(
            (value or 0) for value in resultado
        )

        print(f"Total de valores nulos: {sum_null}")

        # Exibe registros com valores nulos
        if sum_null > 0:

            condicao = None

            for c in df.columns:

                atual = (
                    col(c).isNull() |
                    (trim(col(c).cast("string")) == "")
                )

                condicao = (
                    atual if condicao is None
                    else condicao | atual
                )

            df.filter(condicao).show(truncate=False)

        # Substitui NULLs e textos vazios nas colunas STRING
        print("Substituindo NULLs por Não informado...")

        for column_name, data_type in df.dtypes:

            if data_type == "string":

                df = df.withColumn(
                    column_name,
                    when(
                        col(column_name).isNull() |
                        (trim(col(column_name)) == ""),
                        "Não informado"
                    ).otherwise(col(column_name))
                )

        print("Substituição concluída.")

        # Identifica dados duplicados após o tratamento
        df_duplicados = (
            df.groupBy(*df.columns)
            .agg(count("*").alias("quantidade"))
            .filter(col("quantidade") > 1)
        )

        total_duplicados = df_duplicados.count()

        print(
            f"Grupos de registros duplicados: {total_duplicados}"
        )

        if total_duplicados > 0:
            df_duplicados.show(truncate=False)

        # Confere o DataFrame tratado
        df.show(truncate=False)

        # Armazena o DataFrame tratado
        dataframes_processados.append((table_name, df))

    return dataframes_processados

#=========== CLIENTE BIGQUERY ===========
client = get_bigquery_client()

#=========== CONVERSÃO DOS TIPOS PYSPARK -> BIGQUERY ===========
def spark_type_to_bigquery(data_type):

    if isinstance(data_type, StringType):
        return "STRING"

    elif isinstance(data_type, (
        IntegerType,
        LongType,
        ShortType,
        ByteType
    )):
        return "INTEGER"

    elif isinstance(data_type, (FloatType, DoubleType)):
        return "FLOAT"

    elif isinstance(data_type, BooleanType):
        return "BOOLEAN"

    elif isinstance(data_type, DecimalType):
        return "NUMERIC"

    elif isinstance(data_type, DateType):
        return "DATE"

    elif isinstance(data_type, TimestampType):
        return "TIMESTAMP"

    elif data_type.typeName() == "timestamp_ntz":
        return "DATETIME"

    elif isinstance(data_type, BinaryType):
        return "BYTES"

    elif isinstance(data_type, ArrayType):
        if isinstance(data_type.elementType, ArrayType):
            raise TypeError("BigQuery não suporta arrays aninhados.")
        return spark_type_to_bigquery(data_type.elementType)

    elif isinstance(data_type, StructType):
        return "RECORD"

    elif isinstance(data_type, NullType):
        return "STRING"

    elif isinstance(data_type, MapType):
        raise TypeError(
            "MapType precisa de uma transformação antes da carga."
        )

    else:
        raise TypeError(
            f"Tipo Spark não suportado: {data_type}"
        )

#=========== CONSTRUÇÃO DO SCHEMA BIGQUERY ===========
def create_bigquery_schema(spark_schema):

    schema = []

    for field in spark_schema.fields:

        data_type = field.dataType

        bq_type = spark_type_to_bigquery(data_type)

        mode = (
            "REPEATED"
            if isinstance(data_type, ArrayType)
            else "NULLABLE"
        )

        nested_fields = []

        if isinstance(data_type, StructType):
            nested_fields = create_bigquery_schema(data_type)

        elif isinstance(data_type, ArrayType):
            if isinstance(data_type.elementType, StructType):
                nested_fields = create_bigquery_schema(
                    data_type.elementType
                )

        schema.append(
            bigquery.SchemaField(
                name=field.name,
                field_type=bq_type,
                mode=mode,
                fields=nested_fields
            )
        )

    return schema
















