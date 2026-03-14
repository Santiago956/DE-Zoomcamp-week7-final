import json

from kafka import KafkaConsumer

KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "green-trips"


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=[KAFKA_SERVER],
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=10_000,  # stop after 10s of no new messages
    )

    count_over_5 = 0
    total = 0

    for message in consumer:
        trip = message.value
        total += 1
        if trip.get("trip_distance", 0) > 5.0:
            count_over_5 += 1

    consumer.close()

    print(f"Total trips: {total}")
    print(f"Trips with trip_distance > 5.0: {count_over_5}")


if __name__ == "__main__":
    main()
