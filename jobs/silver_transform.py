"""Databricks batch entry point for normalizing trip records into Delta Silver."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def transform(source: DataFrame) -> tuple[DataFrame, DataFrame]:
    required = {
        "trip_id",
        "service_date",
        "route_id",
        "scheduled_departure",
        "actual_departure",
        "scheduled_arrival",
        "actual_arrival",
        "passenger_count",
    }
    missing = required - set(source.columns)
    if missing:
        raise ValueError(f"source is missing required columns: {', '.join(sorted(missing))}")

    columns = sorted(required)
    # Keep the original strings so quarantined rows show exactly what arrived.
    raw = source.select(*[F.col(name).cast("string").alias(name) for name in columns]).withColumn(
        "_source_row_id", F.monotonically_increasing_id()
    )

    # try_cast returns NULL for bad input; a plain cast raises when ANSI mode is on.
    def clock_minutes(name: str) -> str:
        value = f"trim({name})"
        return (
            f"CASE WHEN {value} RLIKE '^([01][0-9]|2[0-3]):[0-5][0-9]$' "
            f"THEN CAST(substr({value}, 1, 2) AS INT) * 60 + CAST(substr({value}, 4, 2) AS INT) END"
        )

    parsed = raw.select(
        "*",
        F.expr(
            "CASE WHEN trim(service_date) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' "
            "THEN try_cast(trim(service_date) AS DATE) END"
        ).alias("_service_date"),
        F.expr("try_cast(trim(passenger_count) AS INT)").alias("_passenger_count"),
        *[
            F.expr(clock_minutes(name)).alias(f"_{name}")
            for name in columns
            if name.startswith(("scheduled_", "actual_"))
        ],
    )

    is_valid = (
        (F.coalesce(F.trim("trip_id"), F.lit("")) != "")
        & (F.coalesce(F.trim("route_id"), F.lit("")) != "")
        & F.col("_service_date").isNotNull()
        & F.col("_scheduled_departure").isNotNull()
        & F.col("_actual_departure").isNotNull()
        & F.col("_scheduled_arrival").isNotNull()
        & F.col("_actual_arrival").isNotNull()
        & F.coalesce(F.col("_passenger_count") >= 0, F.lit(False))
    )
    # Rank only among valid rows, so an invalid row never hides a later valid one.
    duplicate_window = Window.partitionBy(F.trim("trip_id"), "_is_valid").orderBy("_source_row_id")
    ranked = parsed.withColumn("_is_valid", is_valid).withColumn(
        "_duplicate_rank", F.row_number().over(duplicate_window)
    )
    accepted = F.col("_is_valid") & (F.col("_duplicate_rank") == 1)

    rejected = ranked.filter(~accepted).select(
        *columns,
        F.when(F.col("_is_valid"), "duplicate trip_id")
        .otherwise("required value invalid or missing")
        .alias("rejection_reason"),
    )

    # Nearest-day difference, valid for true delays within -12h to +12h.
    delay = F.pmod(F.col("_actual_arrival") - F.col("_scheduled_arrival") + 720, F.lit(1440)) - 720
    valid = ranked.filter(accepted).select(
        F.trim("trip_id").alias("trip_id"),
        F.col("_service_date").alias("service_date"),
        F.trim("route_id").alias("route_id"),
        *[
            F.trim(name).alias(name)
            for name in ("scheduled_departure", "actual_departure", "scheduled_arrival", "actual_arrival")
        ],
        F.col("_passenger_count").alias("passenger_count"),
        delay.cast("integer").alias("arrival_delay_minutes"),
        (delay <= 5).alias("on_time"),
    )
    return valid, rejected

if __name__ == "__main__":
    spark = SparkSession.builder.appName("trip-silver-transform").getOrCreate()
    source_path = spark.conf.get("pipeline.source_path")
    silver_path = spark.conf.get("pipeline.silver_path")
    quarantine_path = spark.conf.get("pipeline.quarantine_path")
    source = spark.read.option("header", True).csv(source_path)
    silver, rejected = transform(source)
    silver.write.format("delta").mode("append").partitionBy("service_date").save(silver_path)
    rejected.write.format("delta").mode("append").save(quarantine_path)
