import math
from datetime import date, datetime
from decimal import Decimal

from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, IntegerType, LongType, ShortType, ByteType,
    FloatType, DoubleType, BooleanType, DecimalType,
    DateType, TimestampType
)

from etl.gold.connection import (
    get_bigquery_client, PROJECT_ID, SOURCE_DATASET, TARGET_DATASET
)


def read_silver_table(spark, table_name):
    """Lê uma tabela Silver do BigQuery emulator para um DataFrame Spark."""
    client = get_bigquery_client()
    table_id = f"{PROJECT_ID}.{SOURCE_DATASET}.{table_name}"

    try:
        rows = [
            dict(row.items())
            for row in client.query(
                f"SELECT * FROM `{table_id}`"
            ).result()
        ]
    except Exception as exc:
        raise RuntimeError(
            f"Não foi possível ler {table_id}. "
            f"Confirme se a tabela existe na Silver. Erro: {exc}"
        ) from exc

    if not rows:
        raise ValueError(
            f"A tabela {table_id} não possui registros. "
            "Este starter espera tabelas Silver com dados."
        )

    return spark.createDataFrame(rows)


def ensure_dataset(client, dataset_name):
    dataset_id = f"{PROJECT_ID}.{dataset_name}"
    try:
        client.get_dataset(dataset_id)
    except NotFound:
        client.create_dataset(
            bigquery.Dataset(dataset_id),
            exists_ok=True
        )


def spark_type_to_bq(data_type):
    if isinstance(data_type, (IntegerType, LongType, ShortType, ByteType)):
        return "INT64"
    if isinstance(data_type, (FloatType, DoubleType)):
        return "FLOAT64"
    if isinstance(data_type, DecimalType):
        return "NUMERIC"
    if isinstance(data_type, BooleanType):
        return "BOOL"
    if isinstance(data_type, DateType):
        return "DATE"
    if isinstance(data_type, TimestampType):
        return "TIMESTAMP"
    return "STRING"


def python_value(value):
    if value is None:
        return None
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (dict, list, tuple)):
        return str(value)
    return value


def write_gold_table(df, table_name, batch_size=500):
    """
    Grava uma tabela Gold no BigQuery emulator.
    A tabela é recriada a cada execução (WRITE_TRUNCATE lógico).
    """
    client = get_bigquery_client()
    ensure_dataset(client, TARGET_DATASET)

    table_id = f"{PROJECT_ID}.{TARGET_DATASET}.{table_name}"
    schema = [
        bigquery.SchemaField(
            field.name,
            spark_type_to_bq(field.dataType)
        )
        for field in df.schema.fields
    ]

    client.delete_table(table_id, not_found_ok=True)
    table = bigquery.Table(table_id, schema=schema)
    client.create_table(table)

    batch = []
    inserted = 0

    for row in df.toLocalIterator():
        record = {
            key: python_value(value)
            for key, value in row.asDict(recursive=True).items()
        }
        batch.append(record)

        if len(batch) >= batch_size:
            errors = client.insert_rows_json(table_id, batch)
            if errors:
                raise RuntimeError(
                    f"Erro ao inserir lote em {table_id}: {errors[:3]}"
                )
            inserted += len(batch)
            batch = []

    if batch:
        errors = client.insert_rows_json(table_id, batch)
        if errors:
            raise RuntimeError(
                f"Erro ao inserir lote final em {table_id}: {errors[:3]}"
            )
        inserted += len(batch)

    print(f"[GOLD] {table_id}: {inserted} registros gravados.")


def require_columns(df, table_name, columns):
    missing = [name for name in columns if name not in df.columns]
    if missing:
        raise ValueError(
            f"A tabela {table_name} não possui as colunas esperadas: {missing}. "
            f"Colunas encontradas: {df.columns}"
        )


def normalize_text_key(column_name):
    return F.lower(F.trim(F.col(column_name).cast("string")))
