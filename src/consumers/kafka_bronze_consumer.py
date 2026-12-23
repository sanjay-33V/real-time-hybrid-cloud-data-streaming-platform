
import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata

from src.storage.data_lake import get_layer_path, write_jsonl


def consume_to_bronze(
    topic: str,
    group_id: str,
    output_file: str | Path,
    bootstrap_servers: str = "localhost:9092",
    max_messages: int = 0,
    consumer_timeout_ms: int | None = None,
    lineage_file: str | Path | None = None,
) -> int:
    """Consume Kafka events into Bronze and optionally capture source lineage."""

    consumer_options = {
        "bootstrap_servers": bootstrap_servers,
        "group_id": group_id,
        "enable_auto_commit": False,
        "auto_offset_reset": "earliest",
        "max_poll_records": 1,
    }

    if consumer_timeout_ms is not None:
        consumer_options["consumer_timeout_ms"] = consumer_timeout_ms

    consumer = KafkaConsumer(topic, **consumer_options)
    processed_count = 0
    lineage_records = []

    try:
        print(f"Reading Kafka topic: {topic}")
        print(f"Bronze output: {output_file}")

        for message in consumer:
            try:
                record = json.loads(message.value.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                raise ValueError(
                    f"Invalid JSON message at partition "
                    f"{message.partition}, offset {message.offset}"
                ) from error

            if not isinstance(record, dict):
                raise TypeError(
                    f"Expected JSON object at partition "
                    f"{message.partition}, offset {message.offset}"
                )

            # Persist the original event before committing its Kafka offset.
            write_jsonl([record], output_file)

            # Record the actual Kafka source metadata.
            lineage_records.append({
                "event_id": record.get("event_id"),
                "transaction_id": record.get("transaction_id"),
                "schema_version": record.get("schema_version"),
                "source": {
                    "system": "kafka",
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "message_timestamp_ms": message.timestamp,
                },
                "bronze": {
                    "file": str(output_file),
                    "ingested_at": datetime.now(UTC).isoformat(),
                },
            })

            # Commit only after the Bronze write succeeds.
            partition = TopicPartition(message.topic, message.partition)
            consumer.commit({
                partition: OffsetAndMetadata(message.offset + 1, "")
            })

            processed_count += 1
            print(
                f"Bronze record {processed_count}: "
                f"partition={message.partition}, "
                f"offset={message.offset}"
            )

            if max_messages > 0 and processed_count >= max_messages:
                break

    finally:
        consumer.close()

    # Write lineage metadata separately from the original transaction data.
    if lineage_file is not None:
        lineage_path = Path(lineage_file)
        lineage_path.parent.mkdir(parents=True, exist_ok=True)

        with lineage_path.open("w", encoding="utf-8") as file:
            json.dump(lineage_records, file, indent=4, ensure_ascii=False)

        print(f"Kafka lineage metadata: {lineage_path}")

    print(f"\nBronze ingestion completed: {processed_count} records")
    return processed_count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ingest raw Kafka transactions into the Bronze layer."
    )

    parser.add_argument("--topic", default="transactions")
    parser.add_argument("--group-id", default="bronze-ingestion-group")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument(
        "--output",
        default=str(get_layer_path("bronze", "transactions.jsonl")),
    )
    parser.add_argument("--max-messages", type=int, default=0)
    parser.add_argument(
        "--lineage-output",
        default=None,
        help="Optional JSON file for Kafka source lineage metadata.",
    )

    args = parser.parse_args()

    if args.max_messages < 0:
        parser.error("--max-messages cannot be negative")

    consume_to_bronze(
        topic=args.topic,
        group_id=args.group_id,
        output_file=args.output,
        bootstrap_servers=args.bootstrap_servers,
        max_messages=args.max_messages,
        lineage_file=args.lineage_output,
    )


if __name__ == "__main__":
    main()
