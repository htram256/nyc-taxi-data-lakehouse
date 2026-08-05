import json
import sys
import calendar
import urllib.request
from datetime import datetime
from google.cloud import storage



PROJECT_ID = sys.argv[1]
YEAR = sys.argv[2]
MONTH = sys.argv[3]

BUCKET_NAME = f"{PROJECT_ID}-data-lake"


def upload_to_gcs(destination_path: str, data: bytes):
    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(BUCKET_NAME)
    blob = bucket.blob(destination_path)
    blob.upload_from_string(data)
    print(f"Uploaded: gs://{BUCKET_NAME}/{destination_path}")


def download_url(url: str) -> bytes:
    print(f"Downloading: {url}")
    with urllib.request.urlopen(url) as response:
        return response.read()


def ingest_taxi_data():
    for taxi_type in ["yellow", "green"]:
        source_url = (
            f"https://d37ci6vzurychx.cloudfront.net/trip-data/"
            f"{taxi_type}_tripdata_{YEAR}-{MONTH}.parquet"
        )

        destination_path = (
            f"bronze/taxi/{taxi_type}/year={YEAR}/month={MONTH}/"
            f"{taxi_type}_tripdata_{YEAR}-{MONTH}.parquet"
        )

        data = download_url(source_url)
        upload_to_gcs(destination_path, data)

        print(f"[BRONZE] {taxi_type} taxi {YEAR}-{MONTH} uploaded")


def ingest_weather_data():
    last_day = calendar.monthrange(int(YEAR), int(MONTH))[1]
    weather_url = (
        "https://archive-api.open-meteo.com/v1/archive"
        "?latitude=40.7128&longitude=-74.0060"
        "&hourly=temperature_2m,precipitation,wind_speed_10m,relative_humidity_2m"
        f"&start_date={YEAR}-{MONTH}-01"
        f"&end_date={YEAR}-{MONTH}-{last_day}"
        "&timezone=America%2FNew_York"
    )

    data = download_url(weather_url)

    destination_path = f"bronze/weather/year={YEAR}/month={MONTH}/weather.json"
    upload_to_gcs(destination_path, data)

    print(f"[BRONZE] Weather {YEAR}-{MONTH} uploaded")


def ingest_holiday_data():
    holiday_url = f"https://date.nager.at/api/v3/PublicHolidays/{YEAR}/US"

    data = download_url(holiday_url)

    destination_path = f"bronze/holiday/year={YEAR}/holidays.json"
    upload_to_gcs(destination_path, data)

    print(f"[BRONZE] Holidays {YEAR} uploaded")


def main():
    print("Starting Bronze ingestion job")
    print(f"Project: {PROJECT_ID}")
    print(f"Year: {YEAR}")
    print(f"Month: {MONTH}")
    print(f"Bucket: {BUCKET_NAME}")
    print(f"Started at: {datetime.utcnow().isoformat()} UTC")

    ingest_taxi_data()
    ingest_weather_data()
    ingest_holiday_data()

    print("Bronze ingestion completed successfully")


if __name__ == "__main__":
    main()
