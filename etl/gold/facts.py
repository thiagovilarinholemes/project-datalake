from pyspark.sql import Window
from pyspark.sql import functions as F

from etl.gold.common import (
    read_silver_table, require_columns, write_gold_table,
    normalize_text_key
)


def build_fact_covid_daily(spark):
    df = read_silver_table(spark, "Time")
    expected = ["date", "test", "negative", "confirmed", "released", "deceased"]
    require_columns(df, "Time", expected)

    df = (
        df
        .withColumn("date", F.to_date("date"))
        .withColumn("test", F.col("test").cast("long"))
        .withColumn("negative", F.col("negative").cast("long"))
        .withColumn("confirmed", F.col("confirmed").cast("long"))
        .withColumn("released", F.col("released").cast("long"))
        .withColumn("deceased", F.col("deceased").cast("long"))
    )

    w = Window.orderBy("date")
    fact = (
        df
        .withColumn("previous_confirmed", F.lag("confirmed").over(w))
        .withColumn("previous_released", F.lag("released").over(w))
        .withColumn("previous_deceased", F.lag("deceased").over(w))
        .withColumn(
            "new_confirmed",
            F.when(F.col("previous_confirmed").isNull(), F.col("confirmed"))
             .otherwise(F.col("confirmed") - F.col("previous_confirmed"))
        )
        .withColumn(
            "new_released",
            F.when(F.col("previous_released").isNull(), F.col("released"))
             .otherwise(F.col("released") - F.col("previous_released"))
        )
        .withColumn(
            "new_deceased",
            F.when(F.col("previous_deceased").isNull(), F.col("deceased"))
             .otherwise(F.col("deceased") - F.col("previous_deceased"))
        )
        .withColumn(
            "cumulative_positivity_rate",
            F.when(F.col("test") > 0, F.col("confirmed") / F.col("test"))
        )
        .withColumn(
            "case_fatality_rate",
            F.when(F.col("confirmed") > 0, F.col("deceased") / F.col("confirmed"))
        )
        .withColumn(
            "recovery_rate",
            F.when(F.col("confirmed") > 0, F.col("released") / F.col("confirmed"))
        )
        .withColumn(
            "new_confirmed_avg_7d",
            F.avg("new_confirmed").over(w.rowsBetween(-6, 0))
        )
        .drop(
            "previous_confirmed", "previous_released", "previous_deceased"
        )
    )

    write_gold_table(fact, "fact_covid_daily")
    return fact


def build_fact_covid_region_daily(spark):
    df = read_silver_table(spark, "TimeProvince")
    require_columns(
        df, "TimeProvince",
        ["date", "province", "confirmed", "released", "deceased"]
    )

    df = (
        df
        .withColumn("date", F.to_date("date"))
        .withColumn("province", F.trim(F.col("province")))
        .withColumn("confirmed", F.col("confirmed").cast("long"))
        .withColumn("released", F.col("released").cast("long"))
        .withColumn("deceased", F.col("deceased").cast("long"))
    )

    w = Window.partitionBy("province").orderBy("date")
    fact = (
        df
        .withColumn("previous_confirmed", F.lag("confirmed").over(w))
        .withColumn(
            "new_confirmed",
            F.when(F.col("previous_confirmed").isNull(), F.col("confirmed"))
             .otherwise(F.col("confirmed") - F.col("previous_confirmed"))
        )
        .drop("previous_confirmed")
    )

    write_gold_table(fact, "fact_covid_region_daily")
    return fact


def build_fact_patient(spark):
    patients = read_silver_table(spark, "PatientInfo")
    regions = read_silver_table(spark, "Region")

    require_columns(
        patients, "PatientInfo",
        [
            "patient_id", "sex", "age", "country", "province", "city",
            "infection_case", "symptom_onset_date", "confirmed_date",
            "released_date", "deceased_date", "state"
        ]
    )
    require_columns(
        regions, "Region",
        [
            "province", "city", "latitude", "longitude",
            "elderly_population_ratio", "elderly_alone_ratio",
            "nursing_home_count"
        ]
    )

    # Mantém uma linha por province + city no lado da dimensão.
    region_lookup = (
        regions
        .select(
            "province", "city",
            F.col("latitude").alias("region_latitude"),
            F.col("longitude").alias("region_longitude"),
            "elderly_population_ratio",
            "elderly_alone_ratio",
            "nursing_home_count"
        )
        .dropDuplicates(["province", "city"])
        .withColumn("_province_key", normalize_text_key("province"))
        .withColumn("_city_key", normalize_text_key("city"))
    )

    patient = (
        patients
        .withColumn("patient_id", F.col("patient_id").cast("string"))
        .withColumn("symptom_onset_date", F.to_date("symptom_onset_date"))
        .withColumn("confirmed_date", F.to_date("confirmed_date"))
        .withColumn("released_date", F.to_date("released_date"))
        .withColumn("deceased_date", F.to_date("deceased_date"))
        .withColumn("_province_key", normalize_text_key("province"))
        .withColumn("_city_key", normalize_text_key("city"))
    )

    joined = patient.join(
        region_lookup.drop("province", "city"),
        on=["_province_key", "_city_key"],
        how="left"
    )

    fact = (
        joined
        .withColumn(
            "days_symptom_to_confirmation",
            F.datediff("confirmed_date", "symptom_onset_date")
        )
        .withColumn(
            "days_confirmation_to_release",
            F.datediff("released_date", "confirmed_date")
        )
        .withColumn(
            "days_confirmation_to_death",
            F.datediff("deceased_date", "confirmed_date")
        )
        .withColumn(
            "patient_outcome",
            F.when(F.col("deceased_date").isNotNull(), "deceased")
             .when(F.col("released_date").isNotNull(), "released")
             .otherwise("not_released")
        )
        .drop("_province_key", "_city_key")
    )

    write_gold_table(fact, "fact_patient")
    return fact
