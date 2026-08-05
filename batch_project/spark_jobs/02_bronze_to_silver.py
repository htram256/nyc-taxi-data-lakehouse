import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType


PROJECT_ID = sys.argv[1]
YEAR = sys.argv[2]
MONTH = sys.argv[3]

BUCKET = f"gs://{PROJECT_ID}-data-lake"


def build_spark():
    return (
        SparkSession.builder
        .appName("bronze-to-silver-nyc-taxi")
        .getOrCreate()
    )


def col_or_null(df, name, cast_type=None):
    if name in df.columns:
        c = F.col(name)
    else:
        c = F.lit(None)

    return c.cast(cast_type) if cast_type else c


def standardize_taxi(df, service_type):
    if service_type == "yellow":
        pickup_col = "tpep_pickup_datetime"
        dropoff_col = "tpep_dropoff_datetime"
    else:
        pickup_col = "lpep_pickup_datetime"
        dropoff_col = "lpep_dropoff_datetime"

    result = (
        df
        .withColumn("service_type", F.lit(service_type))
        .withColumn("vendor_id", col_or_null(df, "VendorID", IntegerType()))
        .withColumn("pickup_datetime", F.col(pickup_col).cast("timestamp"))
        .withColumn("dropoff_datetime", F.col(dropoff_col).cast("timestamp"))
        .withColumn("passenger_count", col_or_null(df, "passenger_count", IntegerType()))
        .withColumn("trip_distance", col_or_null(df, "trip_distance", DoubleType()))
        .withColumn("rate_code_id", col_or_null(df, "RatecodeID", IntegerType()))
        .withColumn("store_and_fwd_flag", col_or_null(df, "store_and_fwd_flag"))
        .withColumn("pickup_location_id", col_or_null(df, "PULocationID", IntegerType()))
        .withColumn("dropoff_location_id", col_or_null(df, "DOLocationID", IntegerType()))
        .withColumn("payment_type", col_or_null(df, "payment_type", IntegerType()))
        .withColumn("fare_amount", col_or_null(df, "fare_amount", DoubleType()))
        .withColumn("extra", col_or_null(df, "extra", DoubleType()))
        .withColumn("mta_tax", col_or_null(df, "mta_tax", DoubleType()))
        .withColumn("tip_amount", col_or_null(df, "tip_amount", DoubleType()))
        .withColumn("tolls_amount", col_or_null(df, "tolls_amount", DoubleType()))
        .withColumn("improvement_surcharge", col_or_null(df, "improvement_surcharge", DoubleType()))
        .withColumn("total_amount", col_or_null(df, "total_amount", DoubleType()))
        .withColumn("congestion_surcharge", col_or_null(df, "congestion_surcharge", DoubleType()))
        .withColumn("airport_fee", col_or_null(df, "airport_fee", DoubleType()))
    )

    result = result.select(
        "service_type",
        "vendor_id",
        "pickup_datetime",
        "dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "rate_code_id",
        "store_and_fwd_flag",
        "pickup_location_id",
        "dropoff_location_id",
        "payment_type",
        "fare_amount",
        "extra",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "improvement_surcharge",
        "total_amount",
        "congestion_surcharge",
        "airport_fee",
    )

    result = (
        result
        .dropDuplicates()
        .filter(F.col("pickup_datetime").isNotNull())
        .filter(F.col("dropoff_datetime").isNotNull())
        .filter(F.col("pickup_location_id").isNotNull())
        .filter(F.col("dropoff_location_id").isNotNull())
        .filter(F.col("trip_distance") > 0)
        .filter(F.col("fare_amount") > 0)
        .filter(F.col("total_amount") > 0)
        .filter(F.col("dropoff_datetime") > F.col("pickup_datetime"))
        .withColumn(
            "duration_minutes",
            (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60
        )
        .filter(F.col("duration_minutes") > 0)
        .withColumn(
            "revenue_per_mile",
            F.when(F.col("trip_distance") > 0, F.col("total_amount") / F.col("trip_distance"))
        )
        .withColumn(
            "is_airport_trip",
            F.when(F.col("rate_code_id").isin(2, 3), F.lit(True)).otherwise(F.lit(False))
        )
        .withColumn("pickup_date", F.to_date("pickup_datetime"))
        .withColumn("year", F.year("pickup_datetime"))
        .withColumn("month", F.format_string("%02d", F.month("pickup_datetime")))
    )

    return result


def process_taxi(spark):
    yellow_path = f"{BUCKET}/bronze/taxi/yellow/year={YEAR}/month={MONTH}/*.parquet"
    green_path = f"{BUCKET}/bronze/taxi/green/year={YEAR}/month={MONTH}/*.parquet"
    lookup_path = f"{BUCKET}/reference/taxi_lookup.csv"

    yellow_df = spark.read.parquet(yellow_path)
    green_df = spark.read.parquet(green_path)

    yellow_clean = standardize_taxi(yellow_df, "yellow")
    green_clean = standardize_taxi(green_df, "green")

    taxi_df = yellow_clean.unionByName(green_clean)

    lookup_df = (
        spark.read.option("header", True)
        .csv(lookup_path)
        .withColumn("LocationID", F.col("LocationID").cast(IntegerType()))
        .select(
            F.col("LocationID").alias("lookup_location_id"),
            F.col("Borough").alias("pickup_borough"),
            F.col("Zone").alias("pickup_zone"),
            F.col("service_zone").alias("pickup_service_zone"),
        )
    )

    taxi_df = (
        taxi_df
        .join(
            F.broadcast(lookup_df),
            taxi_df.pickup_location_id == lookup_df.lookup_location_id,
            "left"
        )
        .drop("lookup_location_id")
    )

    output_path = f"{BUCKET}/silver/taxi/year={YEAR}/month={MONTH}/"

    taxi_df.write.mode("overwrite").parquet(output_path)

    print(f"[SILVER] Taxi written to {output_path}")
    print(f"[SILVER] Taxi rows: {taxi_df.count()}")


def process_weather(spark):
    weather_path = f"{BUCKET}/bronze/weather/year={YEAR}/month={MONTH}/weather.json"

    raw = spark.read.option("multiLine", True).json(weather_path)

    weather = (
        raw
        .select(
            F.arrays_zip(
                F.col("hourly.time"),
                F.col("hourly.temperature_2m"),
                F.col("hourly.precipitation"),
                F.col("hourly.wind_speed_10m"),
                F.col("hourly.relative_humidity_2m"),
            ).alias("rows")
        )
        .select(F.explode("rows").alias("r"))
        .select(
            F.col("r.time").cast("timestamp").alias("weather_datetime"),
            F.col("r.temperature_2m").cast(DoubleType()).alias("temperature_2m"),
            F.col("r.precipitation").cast(DoubleType()).alias("precipitation"),
            F.col("r.wind_speed_10m").cast(DoubleType()).alias("wind_speed_10m"),
            F.col("r.relative_humidity_2m").cast(DoubleType()).alias("relative_humidity_2m"),
        )
        .withColumn("weather_date", F.to_date("weather_datetime"))
        .withColumn("year", F.year("weather_datetime"))
        .withColumn("month", F.format_string("%02d", F.month("weather_datetime")))
    )

    output_path = f"{BUCKET}/silver/weather/year={YEAR}/month={MONTH}/"

    weather.write.mode("overwrite").parquet(output_path)

    print(f"[SILVER] Weather written to {output_path}")
    print(f"[SILVER] Weather rows: {weather.count()}")


def process_holiday(spark):
    holiday_path = f"{BUCKET}/bronze/holiday/year={YEAR}/holidays.json"

    holiday = (
        spark.read.option("multiLine", True)
        .json(holiday_path)
        .select(
            F.col("date").cast("date").alias("holiday_date"),
            F.col("localName").alias("holiday_local_name"),
            F.col("name").alias("holiday_name"),
            F.col("countryCode").alias("country_code"),
            F.col("global").alias("is_global"),
        )
        .withColumn("year", F.year("holiday_date"))
    )

    output_path = f"{BUCKET}/silver/holiday/year={YEAR}/"

    holiday.write.mode("overwrite").parquet(output_path)

    print(f"[SILVER] Holiday written to {output_path}")
    print(f"[SILVER] Holiday rows: {holiday.count()}")


def main():
    spark = build_spark()

    print("Starting Bronze to Silver job")
    print(f"Project: {PROJECT_ID}")
    print(f"Year: {YEAR}")
    print(f"Month: {MONTH}")
    print(f"Bucket: {BUCKET}")

    process_taxi(spark)
    process_weather(spark)
    process_holiday(spark)

    print("Bronze to Silver completed successfully")

    spark.stop()


if __name__ == "__main__":
    main()