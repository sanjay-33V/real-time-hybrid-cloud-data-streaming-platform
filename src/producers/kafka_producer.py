import argparse
import json
import logging
import random
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError

from src.producers.transaction_generator import (
    generate_transaction,
    load_config,
    validate_transaction_event,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_TOPIC = "transactions"


def create_producer(bootstrap_servers):
    """Create a reliable Kafka producer."""

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        retries=10,
        retry_backoff_ms=1000,
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=30000,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
        ).encode("utf-8"),
    )


def publish_transactions(
    count,
    interval_seconds,
    seed,
    currency="INR",
    bootstrap_servers=DEFAULT_BOOTSTRAP_SERVERS,
    topic=DEFAULT_TOPIC,
    schema_version="1.0",
):
    """Generate, validate and publish transactions to Kafka."""

    if count < 0:
        raise ValueError("Count cannot be negative")

    if interval_seconds < 0:
        raise ValueError("Interval cannot be negative")

    rng = random.Random(seed)

    producer = create_producer(bootstrap_servers)

    published = 0
    failed = 0

    logger.info("Starting Kafka transaction producer")
    logger.info("Kafka broker: %s", bootstrap_servers)
    logger.info("Kafka topic: %s", topic)
    logger.info("Requested events: %s", count)

    try:
        while count == 0 or published + failed < count:
            event = generate_transaction(
                rng=rng,
                currency=currency,
                schema_version=schema_version,
            )

            try:
                validate_transaction_event(event)

                future = producer.send(
                    topic,
                    key=event["transaction_id"],
                    value=event,
                )

                metadata = future.get(timeout=30)

                published += 1

                logger.info(
                    "Published event_id=%s partition=%s offset=%s",
                    event["event_id"],
                    metadata.partition,
                    metadata.offset,
                )

            except (ValueError, TypeError, KafkaError):
                failed += 1
                logger.exception("Failed to publish transaction")

            if count == 0 or published + failed < count:
                time.sleep(interval_seconds)

    except KeyboardInterrupt:
        logger.info("Producer interrupted by user")

    finally:
        producer.flush(timeout=30)
        producer.close(timeout=30)

    logger.info("Producer finished")
    logger.info("Successfully published: %s", published)
    logger.info("Failed events: %s", failed)

    return published, failed


def main():
    config = load_config()

    parser = argparse.ArgumentParser(
        description="Publish synthetic transactions to Kafka"
    )

    parser.add_argument("--count", type=int, default=None)
    parser.add_argument("--interval", type=float, default=None)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--schema-version", choices=["1.0", "2.0"], default=None)

    args = parser.parse_args()

    count = config["count"] if args.count is None else args.count

    interval = (
        config["interval_seconds"]
        if args.interval is None
        else args.interval
    )

    seed = config["seed"] if args.seed is None else args.seed
    currency = config.get("currency", "INR")
    schema_version = config.get("schema_version", "1.0") if args.schema_version is None else args.schema_version

    publish_transactions(
        count=count,
        interval_seconds=interval,
        seed=seed,
        currency=currency,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        schema_version=schema_version,
    )


if __name__ == "__main__":
    main()
