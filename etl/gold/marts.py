from pyspark.sql import Window
from pyspark.sql import functions as F

from etl.gold.common import write_gold_table


def build_mart_covid_overview(fact_daily):
    """
    Data Mart diário com KPIs calculados a partir da fato diária.
    As taxas são acumuladas porque os campos originais de Time são acumulados.
    """
    w = Window.orderBy("date")

    mart = (
        fact_daily
        .withColumn(
            "new_confirmed_avg_7d",
            F.avg("new_confirmed").over(w.rowsBetween(-6, 0))
        )
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .select(
            "date", "date_key", "year", "month",
            "test", "negative", "confirmed", "released", "deceased",
            "new_confirmed", "new_released", "new_deceased",
            "new_confirmed_avg_7d",
            "cumulative_positivity_rate",
            "case_fatality_rate",
            "recovery_rate"
        )
    )

    write_gold_table(mart, "mart_covid_overview")
    return mart
