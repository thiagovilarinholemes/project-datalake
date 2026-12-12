from pyspark.sql import functions as F

from etl.gold.common import (
    read_silver_table, require_columns, write_gold_table
)


def build_dim_date(spark):
    df_time = read_silver_table(spark, "Time")
    require_columns(df_time, "Time", ["date"])

    dates = (
        df_time
        .select(F.to_date("date").alias("date"))
        .filter(F.col("date").isNotNull())
        .distinct()
    )

    bounds = dates.agg(
        F.min("date").alias("min_date"),
        F.max("date").alias("max_date")
    ).first()

    if not bounds["min_date"] or not bounds["max_date"]:
        raise ValueError("Não foi possível determinar o intervalo de datas.")

    dim = (
        spark.range(1)
        .select(
            F.explode(
                F.sequence(
                    F.lit(bounds["min_date"]),
                    F.lit(bounds["max_date"]),
                    F.expr("INTERVAL 1 DAY")
                )
            ).alias("date")
        )
        .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn("month_name", F.date_format("date", "MMMM"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("day_of_week", F.date_format("date", "EEEE"))
        .withColumn("week_of_year", F.weekofyear("date"))
        .withColumn("is_weekend", F.dayofweek("date").isin([1, 7]))
    )

    write_gold_table(dim, "dim_date")
    return dim


def build_dim_region(spark):
    region = read_silver_table(spark, "Region")
    require_columns(
        region, "Region",
        ["code", "province", "city", "latitude", "longitude"]
    )

    # A chave natural é province + city. Remove duplicatas dessa combinação.
    dim = (
        region
        .withColumn("province", F.trim(F.col("province")))
        .withColumn("city", F.trim(F.col("city")))
        .dropDuplicates(["province", "city"])
        .withColumn(
            "region_key",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("province"), F.lit("")),
                    F.coalesce(F.col("city"), F.lit(""))
                ),
                256
            )
        )
        .select(
            "region_key", "code", "province", "city",
            "latitude", "longitude",
            "elementary_school_count", "kindergarten_count",
            "university_count", "academy_ratio",
            "elderly_population_ratio", "elderly_alone_ratio",
            "nursing_home_count"
        )
    )

    write_gold_table(dim, "dim_region")
    return dim
