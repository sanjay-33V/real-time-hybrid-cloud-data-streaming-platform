import argparse
import json
import logging
from pathlib import Path

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata, TopicPartition

from src.processors.stream_processor import TransactionProcessor

logger = logging.getLogger(__name__)

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_TOPIC = "transactions"
DEFAULT_GROUP_ID = "stream-processing-group"
DEFAULT_OUTPUT = "data/processed/transactions.jsonl"


def consume_and_process(
    bootstrap_servers=DEFAULT_BOOTSTRAP_SERVERS,
    topic=DEFAULT_TOPIC,
    group_id=DEFAULT_GROUP_ID,
    output_file=DEFAULT_OUTPUT,
    max_messages=10,
):
    """Consume Kafka events, process them, persist and commit offsets."""

    if max_messages < 0:
        raise ValueError("Maximum messages cannot be negative")

    output_path = Path(output_file)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
    )

    processor = TransactionProcessor()

    processed = 0
    duplicates = 0
    failed = 0

    try:
        with output_path.open("a", encoding="utf-8") as output:
            logger.info("Starting Kafka stream processor")

            for message in consumer:
                try:
                    event = json.loads(message.value.decode("utf-8"))

                    result = processor.process(event)

                    if result is None:
                        duplicates += 1
                    else:
                        output.write(
                            json.dumps(result, ensure_ascii=False) + "\n"
                        )
                        output.flush()
                        processed += 1

                    partition = TopicPartition(
                        message.topic,
                        message.partition,
                    )

                    consumer.commit({
                        partition: OffsetAndMetadata(
                            message.offset + 1,
                            "",
                        )
                    })

                except (ValueError, TypeError, KeyError):
                    failed += 1
                    logger.exception(
                        "Processing failed: partition=%s offset=%s",
                        message.partition,
                        message.offset,
                    )
                    break

                if max_messages and processed + duplicates + failed >= max_messages:
                    break

    except KafkaError:
        logger.exception("Kafka error during stream processing")

    except KeyboardInterrupt:
        logger.info("Stream processing interrupted")

    finally:
        consumer.close()

    logger.info("Stream processing completed")
    logger.info("Processed: %s", processed)
    logger.info("Duplicates: %s", duplicates)
    logger.info("Failed: %s", failed)
    logger.info("Output: %s", output_path)

    return processed, duplicates, failed


def main():
    parser = argparse.ArgumentParser(
        description="Process Kafka transactions using Python"
    )

    parser.add_argument(
        "--bootstrap-servers",
        default=DEFAULT_BOOTSTRAP_SERVERS,
    )
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--group-id", default=DEFAULT_GROUP_ID)
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    parser.add_argument("--max-messages", type=int, default=10)

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    consume_and_process(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        output_file=args.output,
        max_messages=args.max_messages,
    )


if __name__ == "__main__":
    main()
