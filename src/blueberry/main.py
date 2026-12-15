import time

from pyspark.sql import DataFrame, SparkSession, Window
import pyspark.sql.functions as f


def main():
    spark = (
        SparkSession
        .builder
        .appName("Blueberry")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "spark-client")
        .getOrCreate()
    )

    trips = spark.read.parquet("/opt/spark/data/raw/yellow_trip_data.parquet")
    zones = spark.read.csv("/opt/spark/data/raw/taxi-zone-lookup.csv", header=True, inferSchema=True)

    try:
        build_lag(spark, trips)

    finally:
        time.sleep(60)
        spark.stop()


def build_lag(spark: SparkSession, trips):
    clean_trips = clean_data(trips)
    driver_features = build_driver_features(clean_trips)
    driver_features.write.format("noop").mode("overwrite").save()
    driver_features.explain(mode="formatted")
    driver_features.select("idle_minutes_since_last_trip").summary().show()

    surge_logs = generate_surge_logs(spark)
    new_trips = point_in_time_join(clean_trips, surge_logs)
    new_trips.explain(mode="formatted")
    new_trips.write.format("noop").mode("overwrite").save()
    new_trips.select("fare_amount").summary().show()

    test_no_data_leakage(clean_trips, surge_logs)


def clean_data(dataframe: DataFrame, drivers_number: int = 30_000):
    clean_dataframe = (
        dataframe.filter(
            (f.col("tpep_pickup_datetime") >= "2024-01-01")
            & (f.col("tpep_pickup_datetime") < "2024-02-01")
            & (f.col("tpep_dropoff_datetime") >= f.col("tpep_pickup_datetime"))
            & (f.col("total_amount") > 0)
        )
        .withColumn(
            "driver_id",
            (f.pow(f.rand(seed=42), 1.3) * drivers_number).cast("int")
        )
        .withColumn("trip_id", f.monotonically_increasing_id())
    )

    return clean_dataframe


def build_driver_features(dataframe: DataFrame) -> DataFrame:
    df_ts = (dataframe
    .withColumn("pickup_ts", f.unix_timestamp("tpep_pickup_datetime"))
    .withColumn("dropoff_ts", f.unix_timestamp("tpep_dropoff_datetime"))
    .filter(
        (f.col("dropoff_ts") - f.col("pickup_ts") <= 10800) & (f.col("dropoff_ts") - f.col("pickup_ts") > 60))
    )

    window_driver_sequence = Window.partitionBy("driver_id").orderBy("pickup_ts", "trip_id")

    window_last_5_trips = Window.partitionBy("driver_id").orderBy("pickup_ts", "trip_id").rowsBetween(-5, -1)

    window_last_2_hours = Window.partitionBy("driver_id").orderBy("pickup_ts").rangeBetween(-7200, -1)

    window_last_24_hours = Window.partitionBy("driver_id").orderBy("pickup_ts").rangeBetween(-86400, -1)

    is_prev_completed = f.col("prev_dropoff_ts") <= f.col("pickup_ts")

    features_df = (
        df_ts.withColumn("prev_dropoff_ts", f.lag("dropoff_ts", 1).over(window_driver_sequence))
        .withColumn(
            "prev_total_amount_raw", f.lag("total_amount", 1).over(window_driver_sequence)
        )
        # Безопасный лаг суммы: если прошлая поездка ещё не закончилась, ставим NULL
        .withColumn(
            "prev_total_amount",
            f.when(is_prev_completed, f.col("prev_total_amount_raw")).otherwise(
                f.lit(None)
            ),
        )
        # Безопасное время простоя: строго >= 0 (иначе NULL)
        .withColumn(
            "idle_minutes_since_last_trip",
            f.when(
                is_prev_completed,
                f.round((f.col("pickup_ts") - f.col("prev_dropoff_ts")) / 60.0, 2),
            ).otherwise(f.lit(None)),
        )
        .withColumn("avg_amount_last_5_trips", f.avg("total_amount").over(window_last_5_trips))
        .withColumn("avg_distance_last_5_trips", f.avg("trip_distance").over(window_last_5_trips))
        .withColumn("trips_count_last_2h", f.count("trip_id").over(window_last_2_hours))
        .withColumn("revenue_last_2h",
                    f.coalesce(f.sum("total_amount").over(window_last_2_hours), f.lit(0.0)))
        .withColumn("trips_cont_last_24h", f.count("trip_id").over(window_last_24_hours))
        .withColumn("revenue_last_24h",
                    f.coalesce(f.sum("total_amount").over(window_last_24_hours), f.lit(0.0)))
        .drop("prev_total_amount_raw", "pickup_ts", "dropoff_ts", "prev_dropoff_ts")
    )

    return features_df


def generate_surge_logs(spark: SparkSession) -> DataFrame:
    ts_grid = spark.sql("""
    SELECT explode(sequence(
        to_timestamp('2024-01-01 00:00:00'),
        to_timestamp('2024-02-01 00:00:00'),
        interval 15 minutes
    )) AS event_time
    """)

    zones = spark.range(1, 266).withColumnRenamed("id", "PULocationID")

    surge_df = zones.crossJoin(ts_grid).withColumn(
        "surge_multiplier",
        f.round(f.lit(1.0) + f.abs(f.randn(seed=42)) * 0.4, 2),
    )
    return surge_df


def point_in_time_join(
        trips_df: DataFrame, surge_df: DataFrame
) -> DataFrame:
    trips_prepared = trips_df.select(
        "trip_id",
        "PULocationID",
        f.col("tpep_pickup_datetime").alias("event_time"),
        f.lit(1).alias("record_type"),
        f.lit(None).cast("double").alias("surge_multiplier"),
    )

    surge_prepared = surge_df.select(
        f.lit(None).cast("long").alias("trip_id"),
        "PULocationID",
        "event_time",
        f.lit(0).alias(
            "record_type"
        ),
        "surge_multiplier",
    )

    combined = trips_prepared.unionByName(surge_prepared)

    w_asof = (
        Window.partitionBy("PULocationID")
        .orderBy("event_time", "record_type")
        .rowsBetween(Window.unboundedPreceding, 0)
    )

    enriched = (
        combined.withColumn(
            "actual_surge",
            f.last("surge_multiplier", ignorenulls=True).over(w_asof),
        )
        .filter(f.col("record_type") == 1)
        .select(
            "trip_id",
            f.coalesce(f.col("actual_surge"), f.lit(1.0)).alias(
                "actual_surge_multiplier"
            ),
        )
    )

    return trips_df.join(enriched, on="trip_id", how="inner")


def test_no_data_leakage(
        trips_df: DataFrame, surge_df: DataFrame, cutoff_date: str = "2024-01-20"
):
    orig_full = point_in_time_join(trips_df, surge_df)
    orig_past = orig_full.filter(f.col("tpep_pickup_datetime") < cutoff_date)

    corrupted_trips = trips_df.withColumn(
        "total_amount",
        f.when(
            f.col("tpep_pickup_datetime") >= cutoff_date,
            f.col("total_amount") * 1000,
            ).otherwise(f.col("total_amount")),
    )
    corrupted_surge = surge_df.withColumn(
        "surge_multiplier",
        f.when(f.col("event_time") >= cutoff_date, f.lit(999.0)).otherwise(
            f.col("surge_multiplier")
        ),
    )


    corrupted_full = point_in_time_join(corrupted_trips, corrupted_surge)
    corrupted_past = corrupted_full.filter(
        f.col("tpep_pickup_datetime") < cutoff_date
    )

    diff_count = orig_past.exceptAll(corrupted_past).count()
    assert (
            diff_count == 0
    ), f"Обнаружена утечка данных! Изменилось строк: {diff_count}"
    print("Тест пройден: утечек данных из будущего не обнаружено (0 расхождений).")


if __name__ == "__main__":
    main()
