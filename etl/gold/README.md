# Camada Gold — COVID-19 South Korea

Starter inicial da camada Gold com PySpark e BigQuery emulator (LocalCloud).

## Tabelas de entrada esperadas

O código lê estas tabelas do dataset `silver`:

- `Time`
- `TimeProvince`
- `PatientInfo`
- `Region`

Os nomes das tabelas são sensíveis à forma como foram criadas no seu ambiente. Se estiverem em minúsculas, ajuste os nomes nas funções de leitura.

## Tabelas Gold geradas

- `dim_date`
- `dim_region`
- `fact_covid_daily`
- `fact_covid_region_daily`
- `fact_patient`
- `mart_covid_overview`

## Variáveis .env

O código reaproveita as variáveis do projeto e aceita:

```env
GOOGLE_CLOUD_PROJECT=projeto-local
BIGQUERY_EMULATOR_HOST=http://localcloud:5388
BIGQUERY_SILVER_DATASET=silver
BIGQUERY_GOLD_DATASET=gold
```

`GOOGLE_CLOUD_PROJECT` e `BIGQUERY_EMULATOR_HOST` seguem o padrão utilizado no ambiente LocalCloud descrito no projeto.

## Dependências

Garanta que o ambiente onde o processo executa tenha:

- pyspark
- python-dotenv
- google-cloud-bigquery
- google-auth

## Execução

Na raiz do projeto:

```bash
python -m etl.gold.main
```

Execute dentro do container/ambiente que consegue resolver o hostname `localcloud`.

## Observações importantes

1. A implementação pressupõe que a Silver já possui as quatro tabelas de entrada.
2. As tabelas Gold são recriadas a cada execução. Não use este modo se precisar preservar histórico incremental.
3. `Time` e `TimeProvince` são tratados como snapshots acumulados; as colunas `new_*` são diferenças entre snapshots consecutivos.
4. O primeiro registro de cada série recebe o valor acumulado como variação inicial, pois não existe snapshot anterior.
5. `fact_patient` faz LEFT JOIN por `province + city`; a dimensão regional é deduplicada por essa combinação para evitar multiplicação de pacientes.
6. A leitura atual materializa as tabelas BigQuery no driver antes de criar o DataFrame Spark. É adequada para este primeiro conjunto de tabelas de volume moderado, mas deve ser substituída por leitura distribuída para grandes volumes.
7. Os indicadores são descritivos. Correlação entre clima, mobilidade, políticas e casos não comprova causalidade.
