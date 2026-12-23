
import hashlib
import json
import os
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.operators.python import get_current_context

from src.producers.kafka_producer import publish_transactions
from src.consumers.kafka_bronze_consumer import consume_to_bronze
from src.processors.silver_processor import process_bronze_to_silver
from src.analytics.gold_processor import process_silver_to_gold
from src.storage.data_lake import read_jsonl
from src.lineage.lineage_tracker import (
    create_lineage_manifest,
    update_lineage_stage,
    update_schema_versions,
    save_lineage_manifest,
)


PROJECT_ROOT = Path("/opt/airflow/project")
DATA_ROOT = PROJECT_ROOT / "data"
LINEAGE_ROOT = DATA_ROOT / "lineage"

KAFKA_BOOTSTRAP_SERVERS = "kafka:19092"
KAFKA_TOPIC = "airflow_transactions"
CONSUMER_GROUP = "airflow-bronze-ingestion"

EXPECTED_MESSAGES = 5
DAG_ID = "real_time_hybrid_cloud_transaction_pipeline"


def get_run_details():
    context = get_current_context()
    run_id = context["run_id"]
    run_key = hashlib.sha1(run_id.encode()).hexdigest()[:12]

    return run_id, run_key


def get_manifest_path(run_key):
    return LINEAGE_ROOT / f"airflow_{run_key}.json"


def load_or_create_manifest():
    run_id, run_key = get_run_details()
    manifest_path = get_manifest_path(run_key)

    if manifest_path.exists():
        import json
        with manifest_path.open("r", encoding="utf-8") as file:
            manifest = json.load(file)
    else:
        manifest = create_lineage_manifest(
            run_id=run_id,
            run_key=run_key,
            dag_id=DAG_ID,
        )

    return manifest, manifest_path


def persist_stage(
    stage_name,
    status,
    output_path=None,
    record_count=None,
    metadata=None,
):
    manifest, manifest_path = load_or_create_manifest()

    update_lineage_stage(
        manifest=manifest,
        stage_name=stage_name,
        status=status,
        output_path=str(output_path) if output_path else None,
        record_count=record_count,
        metadata=metadata,
    )

    save_lineage_manifest(manifest, manifest_path)


def produce_transactions():
    _, run_key = get_run_details()

    published, failed = publish_transactions(
        count=EXPECTED_MESSAGES,
        interval_seconds=0.5,
        seed=int(run_key[:8], 16),
        currency="INR",
        schema_version="2.0",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic=KAFKA_TOPIC,
    )

    print(f"Published: {published}, Failed: {failed}")

    if published != EXPECTED_MESSAGES or failed != 0:
        raise RuntimeError(
            f"Kafka publishing incomplete: published={published}, failed={failed}"
        )

    persist_stage(
        "kafka",
        "SUCCESS",
        record_count=published,
        metadata={
            "topic": KAFKA_TOPIC,
            "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS,
            "schema_version": "2.0",
        },
    )

    return published


def ingest_bronze():
    _, run_key = get_run_details()

    bronze_file = DATA_ROOT / "bronze" / f"airflow_{run_key}.jsonl"
    kafka_lineage_file = LINEAGE_ROOT / f"kafka_{run_key}.json"

    bronze_file.parent.mkdir(parents=True, exist_ok=True)

    consumed = consume_to_bronze(
        topic=KAFKA_TOPIC,
        group_id=CONSUMER_GROUP,
        output_file=bronze_file,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        max_messages=EXPECTED_MESSAGES,
        consumer_timeout_ms=15000,
        lineage_file=kafka_lineage_file,
    )

    print(f"Consumed: {consumed}")
    print(f"Bronze file: {bronze_file}")

    if consumed != EXPECTED_MESSAGES:
        raise RuntimeError(
            f"Expected {EXPECTED_MESSAGES} messages, but consumed {consumed}"
        )

    records = read_jsonl(bronze_file)
    schema_versions = sorted({
        record.get("schema_version", "unknown")
        for record in records
    })

    manifest, manifest_path = load_or_create_manifest()
    update_schema_versions(manifest, schema_versions)
    save_lineage_manifest(manifest, manifest_path)

    persist_stage(
        "bronze",
        "SUCCESS",
        output_path=bronze_file,
        record_count=consumed,
        metadata={
            "kafka_lineage_file": str(kafka_lineage_file),
            "schema_versions": schema_versions,
        },
    )

    return str(bronze_file)


def process_silver():
    _, run_key = get_run_details()

    bronze_file = DATA_ROOT / "bronze" / f"airflow_{run_key}.jsonl"
    silver_file = DATA_ROOT / "silver" / f"airflow_{run_key}.jsonl"
    rejected_file = DATA_ROOT / "silver" / f"airflow_rejected_{run_key}.jsonl"
    quality_report_file = DATA_ROOT / "quality" / f"airflow_{run_key}.json"

    try:
        summary = process_bronze_to_silver(
            bronze_file=bronze_file,
            silver_file=silver_file,
            rejected_file=rejected_file,
            quality_report_file=quality_report_file,
        )

        print(f"Silver processing summary: {summary}")

        if summary["bronze_records"] != EXPECTED_MESSAGES:
            raise RuntimeError(
                "Silver processing did not receive all Bronze records"
            )

        if summary["silver_records"] == 0:
            raise RuntimeError("No valid records were written to Silver")

        quality_report = summary["quality_report"]
        quality_status = quality_report["status"]

        print(f"Data quality status: {quality_status}")

        if quality_status != "PASS":
            raise RuntimeError(
                f"Data quality gate failed. See report: {quality_report_file}"
            )

        persist_stage(
            "silver",
            "SUCCESS",
            output_path=silver_file,
            record_count=summary["silver_records"],
            metadata={
                "rejected_records": summary["rejected_records"],
                "duplicate_records": summary["duplicate_records"],
                "quality_report_file": str(quality_report_file),
                "quality_status": quality_status,
            },
        )

        return str(silver_file)

    except Exception as exc:
        try:
            persist_stage(
                "silver",
                "FAIL",
                output_path=silver_file,
                metadata={
                    "error": str(exc)[:2000],
                    "quality_report_file": str(quality_report_file),
                },
            )
        except Exception as lineage_error:
            print(f"Could not persist Silver failure lineage: {lineage_error}")

        raise


def process_gold():
    _, run_key = get_run_details()

    silver_file = DATA_ROOT / "silver" / f"airflow_{run_key}.jsonl"
    gold_directory = DATA_ROOT / "gold" / f"airflow_{run_key}"

    summary = process_silver_to_gold(
        silver_file=silver_file,
        gold_directory=gold_directory,
    )

    gold_files = sorted(
        str(path) for path in gold_directory.glob("*.json")
    )

    persist_stage(
        "gold",
        "SUCCESS",
        output_path=gold_directory,
        record_count=sum(
            item.get("transaction_count", 0)
            for item in summary.get("transaction_status_summary", {}).values()
        ),
        metadata={
            "output_files": gold_files,
            "analytics_datasets": list(summary.keys()),
        },
    )

    print(f"Gold processing summary: {summary}")
    print(f"Gold output directory: {gold_directory}")

    return str(gold_directory)


def spark_quality_validation():
    _, run_key = get_run_details()

    report_file = (
        DATA_ROOT / "spark" / "airflow_runs" /
        run_key / "quality" / "quality_report.json"
    )

    url = "http://host.docker.internal:8765/run"
    token = os.environ.get("SPARK_RUNNER_TOKEN")

    try:
        if not token:
            raise RuntimeError("SPARK_RUNNER_TOKEN is not configured")

        payload = json.dumps({"run_key": run_key}).encode("utf-8")

        request = urllib.request.Request(
            url,
            data=payload,
            headers={
                "Content-Type": "application/json",
                "X-Runner-Token": token,
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(request, timeout=1900) as response:
                runner_result = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            error_body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Spark runner returned HTTP {exc.code}: {error_body[:2000]}"
            ) from exc

        if runner_result.get("status") != "PASS":
            raise RuntimeError(
                f"Spark runner did not PASS: {runner_result.get('status')}"
            )

        if not report_file.is_file():
            raise RuntimeError(
                f"Spark quality report not found: {report_file}"
            )

        report = json.loads(report_file.read_text(encoding="utf-8"))

        checks_passed = report.get("checks_passed", 0)
        checks_failed = report.get("checks_failed", 0)

        if (
            report.get("overall_status") != "PASS"
            or checks_passed != 9
            or checks_failed != 0
        ):
            raise RuntimeError(
                f"Spark quality gate failed: "
                f"status={report.get('overall_status')}, "
                f"passed={checks_passed}, failed={checks_failed}"
            )

        persist_stage(
            "spark_quality_validation",
            "SUCCESS",
            output_path=report_file,
            record_count=report.get("silver_records"),
            metadata={
                "overall_status": report.get("overall_status"),
                "checks_passed": checks_passed,
                "checks_failed": checks_failed,
                "input_records": report.get("input_records"),
            },
        )

        manifest, manifest_path = load_or_create_manifest()
        manifest["pipeline_status"] = "SUCCESS"
        manifest["completed_at"] = datetime.now(UTC).isoformat()
        save_lineage_manifest(manifest, manifest_path)

        print(f"Spark quality report: {report_file}")
        print(f"Spark checks passed: {checks_passed}")
        print("Complete pipeline status: SUCCESS")

        return str(report_file)

    except Exception as exc:
        try:
            persist_stage(
                "spark_quality_validation",
                "FAIL",
                output_path=report_file,
                metadata={"error": str(exc)[:2000]},
            )

            manifest, manifest_path = load_or_create_manifest()
            manifest["pipeline_status"] = "FAILED"
            manifest["failed_at"] = datetime.now(UTC).isoformat()
            manifest["failure_reason"] = str(exc)[:2000]
            save_lineage_manifest(manifest, manifest_path)

        except Exception as lineage_error:
            print(f"Could not persist Spark failure lineage: {lineage_error}")

        raise


with DAG(
    dag_id=DAG_ID,
    description="Kafka to Bronze, Silver and Gold with schema evolution and data lineage",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 0,
    },
    tags=[
        "kafka",
        "bronze",
        "silver",
        "gold",
        "hybrid-cloud",
        "schema-evolution",
        "data-lineage",
        "spark",
        "data-quality",
    ],
) as dag:

    produce_task = PythonOperator(
        task_id="produce_transactions",
        python_callable=produce_transactions,
    )

    bronze_task = PythonOperator(
        task_id="ingest_bronze",
        python_callable=ingest_bronze,
    )

    silver_task = PythonOperator(
        task_id="process_silver",
        python_callable=process_silver,
    )

    gold_task = PythonOperator(
        task_id="process_gold",
        python_callable=process_gold,
    )

    spark_quality_task = PythonOperator(
        task_id="spark_quality_validation",
        python_callable=spark_quality_validation,
    )

    produce_task >> bronze_task >> silver_task >> gold_task >> spark_quality_task
