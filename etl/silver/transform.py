
import unicodedata
import re

from google.cloud import bigquery

from etl.silver.utils import (
    get_bigquery_client,
    get_spark_session,
    record_verification,
    convert_value,
    create_bigquery_schema,
    PROJECT_ID
)

# =====================================================
# CONFIGURAÇÕES
# =====================================================

SILVER_DATASET = "silver"
BATCH_SIZE = 1000

# =====================================================
# INICIALIZAÇÃO SPARK
# =====================================================

spark = get_spark_session()

spark.sparkContext.setLogLevel("ERROR")

# =====================================================
# CLIENTE BIGQUERY
# =====================================================

client = get_bigquery_client()


# =====================================================
# NORMALIZAÇÃO DOS NOMES DAS COLUNAS
# =====================================================

def normalize_column_name(column_name):

    # Remove espaços no início e no final
    name = column_name.strip()

    # Remove acentos
    name = unicodedata.normalize("NFKD", name)
    name = name.encode("ascii", "ignore").decode("ascii")

    # Converte para letras minúsculas
    name = name.lower()

    # Substitui caracteres inválidos por _
    name = re.sub(r"[^a-zA-Z0-9_]", "_", name)

    # Remove underscores repetidos
    name = re.sub(r"_+", "_", name)

    # Remove underscores das extremidades
    name = name.strip("_")

    # Garante que não comece com número
    if not name:
        name = "coluna"

    if name[0].isdigit():
        name = f"col_{name}"

    return name


def normalize_dataframe_columns(df):

    original_columns = df.columns

    normalized_columns = [
        normalize_column_name(column)
        for column in original_columns
    ]

    # Verifica nomes duplicados após normalização
    if len(normalized_columns) != len(set(normalized_columns)):

        duplicates = [
            name for name in set(normalized_columns)
            if normalized_columns.count(name) > 1
        ]

        raise ValueError(
            f"Colunas duplicadas após normalização: {duplicates}"
        )

    return df.toDF(*normalized_columns)


# =====================================================
# INSERÇÃO DOS REGISTROS NO BIGQUERY
# =====================================================

def insert_batch(table_id, batch):

    errors = client.insert_rows_json(
        table_id,
        batch
    )

    if errors:
        raise RuntimeError(
            f"Erro ao inserir registros na tabela {table_id}: {errors}"
        )


# =====================================================
# PROCESSAMENTO E CARGA SILVER
# =====================================================

def process_loading():

    dataframes = record_verification()

    for table_name, df in dataframes:

        print("\n" + "=" * 55)
        print(f"PROCESSANDO: {table_name}")
        print("=" * 55)

        try:

            # Normaliza os nomes das colunas
            df = normalize_dataframe_columns(df)

            # Cria o schema do BigQuery
            schema = create_bigquery_schema(df.schema)

            # Nome completo da tabela
            table_id = (
                f"{PROJECT_ID}.{SILVER_DATASET}.{table_name}"
            )

            # =================================================
            # CRIAÇÃO DA TABELA
            # =================================================

            bq_table = bigquery.Table(
                table_id,
                schema=schema
            )

            # Remove a tabela anterior para realizar carga completa
            client.delete_table(
                table_id,
                not_found_ok=True
            )

            # Cria a tabela novamente
            client.create_table(bq_table)

            print(f"\nTabela criada: {table_id}")

            # =================================================
            # INGESTÃO DOS REGISTROS
            # =================================================

            batch = []
            total_inserted = 0

            for row in df.toLocalIterator():

                row_dict = row.asDict(recursive=True)

                converted_row = {
                    key: convert_value(value)
                    for key, value in row_dict.items()
                }

                batch.append(converted_row)

                # Envia quando atingir o tamanho do lote
                if len(batch) >= BATCH_SIZE:

                    insert_batch(table_id, batch)

                    total_inserted += len(batch)

                    print(
                        f"Registros inseridos: {total_inserted}"
                    )

                    batch = []

            # Insere os registros restantes
            if batch:

                insert_batch(table_id, batch)

                total_inserted += len(batch)

            print("\nCarga finalizada:")
            print(f"Tabela: {table_name}")
            print(f"Total inserido: {total_inserted}")

        finally:

            # Libera recursos do DataFrame
            df.unpersist()


# =====================================================
# EXECUÇÃO PRINCIPAL
# =====================================================

if __name__ == "__main__":

    try:

        process_loading()

        print("\n" + "=" * 55)
        print("ETL SILVER FINALIZADO COM SUCESSO!")
        print("=" * 55)

    except Exception as error:

        print("\nERRO DURANTE O ETL:")
        print(error)

        raise

    finally:

        spark.stop()
