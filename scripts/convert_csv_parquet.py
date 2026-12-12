from pathlib import Path
from pyspark.sql import SparkSession

#=========== INICIALIZA A SESSÃO SPARK ===========
spark = (
    SparkSession.builder
    .appName("CSV_to_Parquet")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

#=========== CONFIGURAÇÃO DE DIRETÓRIOS ===========
DIR_ROOT =  Path(__file__).resolve().parent.parent # scripts
DIR_DATASET = DIR_ROOT / "datasets"
DIR_CSV = DIR_DATASET / "csv"
DIR_PARQUET = DIR_DATASET / "parquet"

# #=========== CRIA DESTINO ===========
DIR_PARQUET.mkdir(parents=True, exist_ok=True)

# #=========== CARREGA OS ARQUIVOS CSV DO DIRETÓRIO ===========
files_csv = list(DIR_CSV.glob("*.csv"))
print(f"Total de arquivos CSV: {len(files_csv)}")

##=========== CONVERTE OS ARQUIVOS CSV PARA PARQUET ===========
for file in files_csv:
    try:
        print(f"\nProcessando: {file.name}")

        # Ler CSV
        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("sep", ",")
            .csv(str(file))
        )

        # Nome do diretório de saída
        output_path = DIR_PARQUET / file.stem
        print(f"Salvando em: {output_path}")

        # Converter para Parquet
        df.write \
            .mode("overwrite") \
            .parquet(str(output_path))

        print(f"Convertido com sucesso: {file.name}")
        print(f"Registros: {df.count()}")
        print(f"Colunas: {len(df.columns)}")
        
    except Exception as e:
        print(f"Erro ao converter {file.name}: {e}")

# Encerrar Spark
spark.stop()

print("\nProcessamento finalizado!")