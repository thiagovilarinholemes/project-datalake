from pathlib import Path
from pyspark.sql import SparkSession
import os
from dotenv import load_dotenv
import re

#=========== CONFIGURAÇÕES DOS DIRETÓRIOS ===========
DIR_ROOT =  Path(__file__).resolve().parent.parent
DIR_DATASET = DIR_ROOT / "datasets"
DIR_CSV = DIR_DATASET / "csv"
DIR_PARQUET = DIR_DATASET / "parquet"

load_dotenv(DIR_ROOT / ".env", override=True)
JDBC_JARS = DIR_ROOT / "jars"
JDBC_JAR = JDBC_JARS / "mysql-connector-j-8.4.0.jar"

if not JDBC_JAR.exists():
    raise FileNotFoundError(
        f"Driver JDBC não encontrado: {JDBC_JAR}"
    )

if not JDBC_JARS.exists():
    raise FileNotFoundError(
        f"Diretório JARS não encontrado: {JDBC_JARS}"
    )
#=========== INICIALIZA A SESSÃO SPARK ===========

spark = (
    SparkSession.builder
    .appName("Parquet_to_MySQL")
    .config("spark.jars", str(JDBC_JAR))
    .config("spark.driver.extraClassPath", str(JDBC_JAR))
    .getOrCreate()
)
# RETIRA OS INFO E WARN
spark.sparkContext.setLogLevel("ERROR")

#=========== CONFIGURAÇÃO DE DIRETÓRIOS ===========
MYSQL_HOST = os.getenv("DB_HOST")
MYSQL_PORT = os.getenv("DB_PORT")
MYSQL_DATABASE = os.getenv("DB_NAME")
MYSQL_USER = os.getenv("DB_USER")
MYSQL_PASSWORD = os.getenv("DB_PASSWORD")

if not MYSQL_PASSWORD:
    raise ValueError("MYSQL_PASSWORD não configurada.")

#=========== URL JDBC ===========
JDBC_URL = (
    f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/"
    f"{MYSQL_DATABASE}?useSSL=false&allowPublicKeyRetrieval=true"
    "&serverTimezone=UTC"
)

# LOCALIZAÇÃO DOS ARQUIVOS PARQUET ===========
datasets = [
    path for path in DIR_PARQUET.iterdir()
    if path.is_dir() and list(path.glob("*.parquet"))
]
print(f"Datasets encontrados: {len(datasets)}")

#=========== GRAVANDO NO MYSQL ===========
for dataset in datasets:
    table_name = dataset.name

    # VALIDAR NOME DA TABELA
    if not re.fullmatch(r"[A-Za-z0-9_]+", table_name):
        print(f"Nome de tabela inválido: {table_name}")
        continue

    try:
        print(f"\nImportando: {table_name}")

        # LER PARQUET
        df = spark.read.parquet(str(dataset))

        total = df.count()

        # GRAVAR NO MYSQL
        (
            df.write
            .format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", table_name)
            .option("user", MYSQL_USER)
            .option("password", MYSQL_PASSWORD)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .option("batchsize", "1000")
            .mode("overwrite")
            .save()
        )

        print(f"Tabela criada: {table_name}")
        print(f"Registros importados: {total}")

    except Exception as e:
        print(f"Erro ao importar {table_name}: {e}")

spark.stop()

print("\nImportação finalizada!")









