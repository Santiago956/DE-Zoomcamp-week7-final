import json
import math
import os
from time import time

import pandas as pd
from kafka import KafkaProducer


PARQUET_URL = os.getenv(
    "GREEN_TRIPS_URL",
    "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2025-10.parquet",
)
KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "green-trips")

COLUMNS = [
    "lpep_pickup_datetime",
    "lpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "tip_amount",
    "total_amount",
]


def load_dataframe() -> pd.DataFrame:
    df = pd.read_parquet(PARQUET_URL, columns=COLUMNS)
    datetime_columns = ["lpep_pickup_datetime", "lpep_dropoff_datetime"]
    for column in datetime_columns:
        df[column] = df[column].astype(str)
    return df


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


def main() -> None:
    producer = create_producer()
    df = load_dataframe()

    t0 = time()

    for record in df.to_dict(orient="records"):
        record = {
            key: (None if isinstance(value, float) and math.isnan(value) else value)
            for key, value in record.items()
        }
        producer.send(TOPIC_NAME, value=record)

    producer.flush()

    t1 = time()
    print(f"took {(t1 - t0):.2f} seconds")


if __name__ == "__main__":
    main()