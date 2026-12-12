# <img src="docs/icon.png" style="width: 35px"/> Projeto Data Lake – ETL com PySpark

## Sobre o projeto

Este projeto tem como objetivo realizar a extração, transformação e ingestão de dados a partir de arquivos CSV, utilizando **PySpark** como principal ferramenta de processamento.

O fluxo de dados contempla a conversão dos arquivos CSV para o formato Parquet, a ingestão dos dados em um banco de dados MySQL e a utilização do **LocalCloud BigQuery**, um emulador dos serviços do Google Cloud Platform (GCP), para simular operações no ambiente BigQuery.

## Tecnologias utilizadas

- **Python:** linguagem de programação.
- **PySpark:** processamento e transformação de dados distribuídos.
- **MySQL:** banco de dados relacional.
- **Parquet:** formato colunar para armazenamento de dados.
- **LocalCloud BigQuery:** emulador do serviço BigQuery do GCP.
- **Docker:** gerenciamento do ambiente de execução dos serviços.

## Estrutura do projeto

O projeto está organizado da seguinte forma:

```text
project-datalake/
│
├── datasets/
│   ├── csv/
│   └── parquet/
│
├── etl/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── jars/
│   └── mysql-connector-j-8.4.0.jar
│
├── scripts/
│   ├── convert_csv_parquet.py
│   └── import_parquet_mysql.py
│
├── URL_LOCALCLOUD.md
└── README.md
```

## Arquitetura de dados

A arquitetura adotada segue o conceito de **Arquitetura Medalhão (Medallion Architecture)**, dividida em três camadas:

- **Bronze:** camada responsável pela ingestão e armazenamento dos dados em seu formato original ou com transformações mínimas.
- **Silver:** camada destinada à limpeza, padronização, validação e enriquecimento dos dados.
- **Gold:** camada responsável pela consolidação e modelagem dos dados, disponibilizando informações preparadas para análises e construção de dashboards.

Os scripts responsáveis pelos processos de ETL estão organizados na pasta `etl/`, dentro dos respectivos diretórios de cada camada.

## Scripts disponíveis

A pasta `scripts/` contém os seguintes arquivos:

### `convert_csv_parquet.py`

Responsável pela leitura dos arquivos CSV e conversão para o formato Parquet utilizando PySpark.

### `import_parquet_mysql.py`

Responsável pela leitura dos arquivos Parquet e ingestão dos dados no banco de dados MySQL.

## Conectividade

A pasta `jars/` contém o conector JDBC do MySQL (`mysql-connector-j-8.4.0.jar`), necessário para estabelecer a comunicação entre o PySpark e o banco de dados.

O arquivo `URL_LOCALCLOUD.md` contém o endereço utilizado para acessar o emulador LocalCloud BigQuery.

Para obter mais informações sobre o emulador, consulte a documentação oficial:

https://local.cloud/

## Licença
<a href="LICENSE">Licença MIT</a>

## 👨‍💻 Autor

**Thiago Vilarinho Lemes** \
👤 Autor: Thiago Vilarinho Lemes <br>
💻 Engenheiro e Analista de Dados.\
🏠 Home: https://thiagovlemes.netlify.app/ \
🔗 LinkedIn: <a href="https://www.linkedin.com/in/thiago-v-lemes-b1232727" target="_blank">Thiago Lemes</a><br>
✉️ e-mail: contatothiagolemes@gmail.com | lemes_vilarinho@yahoo.com.br


Principais áreas:

```text
Data Engineering
Docker
Kafka
Python
SQL
Apache Airflow
Docker
PostgreSQL
Data Lake
ETL
APIs
Cloud
IoT
Machine Learning
Generative AI
```