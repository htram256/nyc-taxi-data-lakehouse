import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# =============================================================================
# Arguments
# =============================================================================
#
# Cách gọi:
#
# python 03_silver_to_staging.py PROJECT_ID YEAR MONTH
#
# Mặc định chỉ kiểm tra schema, không ghi BigQuery.
#
# Muốn ghi thật phải truyền thêm:
#
# python 03_silver_to_staging.py PROJECT_ID YEAR MONTH write
#

if len(sys.argv) < 4:
    raise ValueError(
        "Usage: 03_silver_to_staging.py "
        "<PROJECT_ID> <YEAR> <MONTH> [validate|write]"
    )


PROJECT_ID = sys.argv[1]
YEAR = str(sys.argv[2])
MONTH = str(sys.argv[3]).zfill(2)

RUN_MODE = (
    sys.argv[4].lower()
    if len(sys.argv) >= 5
    else "validate"
)


# =============================================================================
# Configuration
# =============================================================================

DATASET = "nyc_taxi_staging"

BUCKET = f"gs://{PROJECT_ID}-data-lake"

TAXI_INPUT_PATH = (
    f"{BUCKET}/silver/taxi/"
    f"year={YEAR}/month={MONTH}/*.parquet"
)

WEATHER_INPUT_PATH = (
    f"{BUCKET}/silver/weather/"
    f"year={YEAR}/month={MONTH}/*.parquet"
)

TAXI_TARGET_TABLE = (
    f"{PROJECT_ID}.{DATASET}.stg_taxi_trips"
)

WEATHER_TARGET_TABLE = (
    f"{PROJECT_ID}.{DATASET}.stg_weather"
)


# =============================================================================
# Spark
# =============================================================================

spark = (
    SparkSession.builder
    .appName("silver-to-staging-nyc-taxi")
    .getOrCreate()
)


# =============================================================================
# Taxi: Silver -> staging schema
# =============================================================================

taxi_raw = spark.read.parquet(
    TAXI_INPUT_PATH
)

taxi_df = taxi_raw.select(
    F.col("service_type").cast("string").alias("service_type"),
    F.col("vendor_id").cast("integer").alias("vendor_id"),

    F.col("pickup_datetime")
    .cast("timestamp")
    .alias("pickup_datetime"),

    F.col("dropoff_datetime")
    .cast("timestamp")
    .alias("dropoff_datetime"),

    F.col("passenger_count")
    .cast("integer")
    .alias("passenger_count"),

    F.col("trip_distance")
    .cast("double")
    .alias("trip_distance"),

    F.col("rate_code_id")
    .cast("integer")
    .alias("rate_code_id"),

    F.col("store_and_fwd_flag")
    .cast("string")
    .alias("store_and_fwd_flag"),

    F.col("pickup_location_id")
    .cast("integer")
    .alias("pickup_location_id"),

    F.col("dropoff_location_id")
    .cast("integer")
    .alias("dropoff_location_id"),

    F.col("payment_type")
    .cast("integer")
    .alias("payment_type"),

    F.col("fare_amount")
    .cast("double")
    .alias("fare_amount"),

    F.col("extra")
    .cast("double")
    .alias("extra"),

    F.col("mta_tax")
    .cast("double")
    .alias("mta_tax"),

    F.col("tip_amount")
    .cast("double")
    .alias("tip_amount"),

    F.col("tolls_amount")
    .cast("double")
    .alias("tolls_amount"),

    F.col("improvement_surcharge")
    .cast("double")
    .alias("improvement_surcharge"),

    F.col("total_amount")
    .cast("double")
    .alias("total_amount"),

    F.col("congestion_surcharge")
    .cast("double")
    .alias("congestion_surcharge"),

    F.col("airport_fee")
    .cast("double")
    .alias("airport_fee"),

    F.col("duration_minutes")
    .cast("double")
    .alias("duration_minutes"),

    F.col("revenue_per_mile")
    .cast("double")
    .alias("revenue_per_mile"),

    F.col("is_airport_trip")
    .cast("boolean")
    .alias("is_airport_trip"),

    F.col("pickup_date")
    .cast("date")
    .alias("pickup_date"),

    F.col("year")
    .cast("integer")
    .alias("year"),

    # Taxi staging hiện lưu month dưới dạng STRING.
    F.col("month")
    .cast("string")
    .alias("month"),

    F.col("pickup_borough")
    .cast("string")
    .alias("pickup_borough"),

    F.col("pickup_zone")
    .cast("string")
    .alias("pickup_zone"),

    F.col("pickup_service_zone")
    .cast("string")
    .alias("pickup_service_zone"),
)


# =============================================================================
# Weather: Silver -> staging schema
# =============================================================================

weather_raw = spark.read.parquet(
    WEATHER_INPUT_PATH
)

weather_columns = set(weather_raw.columns)

# Hỗ trợ cả hai schema:
# - Schema cũ: weather_datetime
# - Schema thực tế hiện tại: time
if "weather_datetime" in weather_columns:
    weather_time = F.date_format(
        F.col("weather_datetime").cast("timestamp"),
        "yyyy-MM-dd'T'HH:mm",
    )
elif "time" in weather_columns:
    weather_time = F.col("time").cast("string")
else:
    raise ValueError(
        "Weather Silver must contain either "
        "'weather_datetime' or 'time'. "
        f"Actual columns: {sorted(weather_columns)}"
    )

weather_df = weather_raw.select(
    weather_time.alias("time"),

    F.col("temperature_2m")
    .cast("double")
    .alias("temperature_2m"),

    F.col("precipitation")
    .cast("double")
    .alias("precipitation"),

    F.col("wind_speed_10m")
    .cast("double")
    .alias("wind_speed_10m"),

    F.col("relative_humidity_2m")
    .cast("integer")
    .alias("relative_humidity_2m"),

    F.col("year")
    .cast("integer")
    .alias("year"),

    F.col("month")
    .cast("integer")
    .alias("month"),
)

# =============================================================================
# Validation mode
# =============================================================================

print("=" * 80)
print(f"Run mode: {RUN_MODE}")
print(f"Taxi input: {TAXI_INPUT_PATH}")
print(f"Weather input: {WEATHER_INPUT_PATH}")
print("=" * 80)

print("\nTaxi staging schema:")
taxi_df.printSchema()

print("\nWeather staging schema:")
weather_df.printSchema()


if RUN_MODE == "validate":
    print("\nVALIDATION ONLY")
    print("No data was written to BigQuery.")
    print(
        "To write data, pass 'write' as the fourth argument."
    )

    spark.stop()
    sys.exit(0)


# =============================================================================
# Write BigQuery
# =============================================================================


def period_exists(
    table_name,
    year_value,
    month_value,
):
    """Kiểm tra bảng BigQuery đã có dữ liệu của tháng cần chạy chưa."""

    existing_df = (
        spark.read
        .format("bigquery")
        .option("table", table_name)
        .option("parentProject", PROJECT_ID)
        .load()
        .select(
            "year",
            "month",
        )
        .filter(
            (F.col("year") == F.lit(year_value))
            &
            (F.col("month") == F.lit(month_value))
        )
        .limit(1)
    )

    return existing_df.count() > 0


# Taxi lưu month dưới dạng STRING: "01", "02", ...
taxi_period_exists = period_exists(
    TAXI_TARGET_TABLE,
    int(YEAR),
    MONTH,
)

# Weather lưu month dưới dạng INTEGER: 1, 2, ...
weather_period_exists = period_exists(
    WEATHER_TARGET_TABLE,
    int(YEAR),
    int(MONTH),
)

if RUN_MODE == "check":
    print(
        f"TAXI EXISTS {YEAR}-{MONTH}: "
        f"{taxi_period_exists}"
    )
    print(
        f"WEATHER EXISTS {YEAR}-{MONTH}: "
        f"{weather_period_exists}"
    )
    print("CHECK ONLY - no data was written to BigQuery.")

    spark.stop()
    sys.exit(0)



if taxi_period_exists:
    print(
        f"SKIP TAXI: {YEAR}-{MONTH} already exists "
        f"in {TAXI_TARGET_TABLE}"
    )
else:
    print(
        f"Writing taxi {YEAR}-{MONTH} "
        f"to {TAXI_TARGET_TABLE}"
    )

    (
        taxi_df.write
        .format("bigquery")
        .option(
            "table",
            TAXI_TARGET_TABLE,
        )
        .option(
            "writeMethod",
            "direct",
        )
        .mode("append")
        .save()
    )


if weather_period_exists:
    print(
        f"SKIP WEATHER: {YEAR}-{MONTH} already exists "
        f"in {WEATHER_TARGET_TABLE}"
    )
else:
    print(
        f"Writing weather {YEAR}-{MONTH} "
        f"to {WEATHER_TARGET_TABLE}"
    )

    (
        weather_df.write
        .format("bigquery")
        .option(
            "table",
            WEATHER_TARGET_TABLE,
        )
        .option(
            "writeMethod",
            "direct",
        )
        .mode("append")
        .save()
    )


print("\nSilver to Staging completed safely.")

spark.stop()
