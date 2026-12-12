

from pathlib import Path
import math
import base64
import re
import unicodedata

from datetime import datetime, date, timezone
from decimal import Decimal

from pyspark.sql.types import (
    StringType,
    IntegerType,
    LongType,
    ShortType,
    ByteType,
    FloatType,
    DoubleType,
    BinaryType,
    ArrayType,
    BooleanType,
    DecimalType,
    DateType,
    TimestampType,
    StructType,
    MapType,
    NullType
)

from google.cloud import bigquery

from etl.bronze.utils import (
    get_bigquery_client,
    get_spark_session,
    spark_read_mysql,
    read_tables_mysql,
    PROJECT_ID,
    BIGQUERY_BRONZE_DATASET
)


# =====================================================
# CONFIGURAÇÕES
# =====================================================

BATCH_SIZE = 1000

spark = get_spark_session()
client = get_bigquery_client()


# =====================================================
# NORMALIZAÇÃO DOS NOMES
# =====================================================

def normalize_column_name(column_name):
    """
    Padroniza nomes de colunas para o BigQuery.
    """

    original_name = str(column_name)

    column_name = original_name.strip()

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
            f"Nome de coluna inválido: {original_name!r}"
        )

    if column_name[0].isdigit():
        column_name = f"col_{column_name}"

    return column_name.lower()


def normalize_dataframe_columns(df):
    """
    Normaliza os nomes das colunas do DataFrame Spark.
    """

    original_columns = df.columns

    normalized_columns = [
        normalize_column_name(column)
        for column in original_columns
    ]

    # Verifica nomes duplicados após a normalização
    if len(normalized_columns) != len(set(normalized_columns)):

        duplicates = [
            name
            for name in set(normalized_columns)
            if normalized_columns.count(name) > 1
        ]

        raise ValueError(
            f"Colunas duplicadas após normalização: {duplicates}. "
            f"Colunas originais: {original_columns}"
        )

    # Renomeia todas as colunas de uma vez
    df = df.toDF(*normalized_columns)

    return df


# =====================================================
# CONVERSÃO DOS TIPOS PYSPARK PARA BIGQUERY
# =====================================================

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
            raise TypeError(
                "BigQuery não suporta arrays aninhados."
            )

        return spark_type_to_bigquery(
            data_type.elementType
        )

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


# =====================================================
# CONSTRUÇÃO DO SCHEMA BIGQUERY
# =====================================================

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

            nested_fields = create_bigquery_schema(
                data_type
            )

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


# =====================================================
# CONVERSÃO DOS VALORES PARA JSON BIGQUERY
# =====================================================

def convert_value(value):

    if value is None:
        return None

    if isinstance(value, Decimal):
        return str(value)

    if isinstance(value, datetime):

        if value.tzinfo is None:
            value = value.replace(
                tzinfo=timezone.utc
            )

        return value.isoformat()

    if isinstance(value, date):
        return value.isoformat()

    if isinstance(value, bytes):
        return base64.b64encode(
            value
        ).decode("utf-8")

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


# =====================================================
# CRIAÇÃO DA TABELA BRONZE
# =====================================================

def create_bronze_table(table_id, schema):

    # Remove a tabela anterior, se existir.
    # Esta estratégia faz uma carga completa (full refresh).
    client.delete_table(
        table_id,
        not_found_ok=True
    )

    bq_table = bigquery.Table(
        table_id,
        schema=schema
    )

    client.create_table(bq_table)

    print(f"Tabela criada: {table_id}")


# =====================================================
# INSERÇÃO DOS REGISTROS EM LOTES
# =====================================================

def insert_batch(table_id, batch):

    errors = client.insert_rows_json(
        table_id,
        batch
    )

    if errors:

        raise RuntimeError(
            f"Erro ao inserir registros em {table_id}: {errors}"
        )

    return len(batch)


# =====================================================
# PROCESSAMENTO E CARGA BRONZE
# =====================================================

def extract_mysql_to_bronze():

    table_names = read_tables_mysql()

    if not table_names:
        print("Nenhuma tabela encontrada no MySQL.")
        return

    total_tables = len(table_names)
    processed_tables = 0

    for table_name in table_names:

        print("\n" + "=" * 55)
        print(f"PROCESSANDO: {table_name}")
        print("=" * 55)

        df = None

        try:

            # -----------------------------------------
            # EXTRAÇÃO DO MYSQL
            # -----------------------------------------

            df = spark_read_mysql(table_name)

            # -----------------------------------------
            # NORMALIZAÇÃO DAS COLUNAS
            # -----------------------------------------

            df = normalize_dataframe_columns(df)

            print("\nSchema PySpark:")
            df.printSchema()

            print("\nColunas normalizadas:")
            print(df.columns)

            # -----------------------------------------
            # CRIAÇÃO DO SCHEMA BIGQUERY
            # -----------------------------------------

            schema = create_bigquery_schema(
                df.schema
            )

            # -----------------------------------------
            # NOME COMPLETO DA TABELA
            # -----------------------------------------

            table_id = (
                f"{PROJECT_ID}."
                f"{BIGQUERY_BRONZE_DATASET}."
                f"{table_name}"
            )

            # -----------------------------------------
            # CRIAÇÃO DA TABELA
            # -----------------------------------------

            create_bronze_table(
                table_id,
                schema
            )

            # -----------------------------------------
            # INGESTÃO DOS REGISTROS
            # -----------------------------------------

            batch = []
            total_inserted = 0

            for row in df.toLocalIterator():

                row_dict = row.asDict(
                    recursive=True
                )

                converted_row = {
                    key: convert_value(value)
                    for key, value in row_dict.items()
                }

                batch.append(converted_row)

                if len(batch) >= BATCH_SIZE:

                    inserted = insert_batch(
                        table_id,
                        batch
                    )

                    total_inserted += inserted

                    print(
                        f"Registros inseridos: {total_inserted}"
                    )

                    batch = []

            # -----------------------------------------
            # ÚLTIMO LOTE
            # -----------------------------------------

            if batch:

                inserted = insert_batch(
                    table_id,
                    batch
                )

                total_inserted += inserted

            # -----------------------------------------
            # RESULTADO
            # -----------------------------------------

            print("\nTabela processada:", table_name)
            print("Total inserido:", total_inserted)

            processed_tables += 1

        except Exception as e:

            print(
                f"\nERRO AO PROCESSAR {table_name}: {str(e)}"
            )

            raise

    # =================================================
    # RESUMO
    # =================================================

    print("\n" + "=" * 55)
    print("ETL FINALIZADO COM SUCESSO!")
    print("=" * 55)

    print(f"Tabelas encontradas: {total_tables}")
    print(f"Tabelas processadas: {processed_tables}")


# =====================================================
# EXECUÇÃO PRINCIPAL
# =====================================================

if __name__ == "__main__":

    try:

        extract_mysql_to_bronze()

    finally:

        spark.stop()

        print("\nSessão Spark encerrada.")
