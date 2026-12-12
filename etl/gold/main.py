from etl.gold.connection import get_spark_session
from etl.gold.dimensions import build_dim_date, build_dim_region
from etl.gold.facts import (
    build_fact_covid_daily,
    build_fact_covid_region_daily,
    build_fact_patient
)
from etl.gold.marts import build_mart_covid_overview


def main():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n========== GOLD: DIMENSÕES ==========")
        build_dim_date(spark)
        build_dim_region(spark)

        print("\n========== GOLD: FATOS ==========")
        fact_daily = build_fact_covid_daily(spark)
        build_fact_covid_region_daily(spark)
        build_fact_patient(spark)

        print("\n========== GOLD: DATA MARTS ==========")
        build_mart_covid_overview(fact_daily)

        print("\nCamada Gold inicializada com sucesso.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
