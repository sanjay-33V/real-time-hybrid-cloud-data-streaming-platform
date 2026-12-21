
import argparse
import json
import logging

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata, TopicPartition

from src.producers.transaction_generator import validate_transaction_event

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_TOPIC = "transactions"
DEFAULT_GROUP_ID = "transaction-processing-group"


def deserialize_message(message):
    """Convert Kafka JSON bytes into a Python dictionary."""

    try:
        event = json.loads(message.decode("utf-8"))

        if not isinstance(event, dict):
            raise TypeError(
                "Transaction message must be a JSON object"
            )

        return event

    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Invalid JSON message") from exc


def create_consumer(
    bootstrap_servers,
    topic,
    group_id,
):
    """Create a Kafka consumer with manual offset management."""

    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
        key_deserializer=lambda key: (
            key.decode("utf-8") if key else None
        ),
    )


def process_transaction(event):
    """Validate and process one transaction event."""

    validate_transaction_event(event)

    logger.info(
        "Processed transaction_id=%s amount=₹%.2f status=%s",
        event["transaction_id"],
        event["amount"],
        event["status"],
    )


def consume_transactions(
    bootstrap_servers=DEFAULT_BOOTSTRAP_SERVERS,
    topic=DEFAULT_TOPIC,
    group_id=DEFAULT_GROUP_ID,
    max_messages=10,
):
    """Consume, validate and commit individual message offsets."""

    if max_messages < 0:
        raise ValueError("Maximum messages cannot be negative")

    consumer = create_consumer(
        bootstrap_servers,
        topic,
        group_id,
    )

    processed = 0
    failed = 0

    logger.info("Starting Kafka transaction consumer")
    logger.info("Kafka broker: %s", bootstrap_servers)
    logger.info("Kafka topic: %s", topic)
    logger.info("Consumer group: %s", group_id)

    try:
        for message in consumer:
            try:
                event = deserialize_message(message.value)

                process_transaction(event)

                partition = TopicPartition(
                    message.topic,
                    message.partition,
                )

                # Commit only the next offset for this message.
                consumer.commit({
                    partition: OffsetAndMetadata(
                        message.offset + 1,
                        "",
                    )
                })

                processed += 1

                logger.info(
                    "Committed offset=%s partition=%s",
                    message.offset + 1,
                    message.partition,
                )

            except (ValueError, TypeError, KeyError):
                failed += 1

                logger.exception(
                    "Transaction processing failed at partition=%s offset=%s",
                    message.partition,
                    message.offset,
                )

                # Stop to avoid committing past the failed message.
                break

            if max_messages and processed + failed >= max_messages:
                break

    except KafkaError:
        logger.exception("Kafka consumer error")

    except KeyboardInterrupt:
        logger.info("Consumer interrupted by user")

    finally:
        consumer.close()

    logger.info("Consumer finished")
    logger.info("Successfully processed: %s", processed)
    logger.info("Failed messages: %s", failed)

    return processed, failed


def main():
    parser = argparse.ArgumentParser(
        description="Consume and validate Kafka transactions"
    )

    parser.add_argument(
        "--bootstrap-servers",
        default=DEFAULT_BOOTSTRAP_SERVERS,
    )

    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
    )

    parser.add_argument(
        "--group-id",
        default=DEFAULT_GROUP_ID,
    )

    parser.add_argument(
        "--max-messages",
        type=int,
        default=10,
    )

    args = parser.parse_args()

    consume_transactions(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        max_messages=args.max_messages,
    )


if __name__ == "__main__":
    main()
