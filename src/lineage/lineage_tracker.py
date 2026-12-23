
import json
from datetime import UTC, datetime
from pathlib import Path


def utc_now() -> str:
    """Return the current UTC timestamp."""
    return datetime.now(UTC).isoformat()


def create_lineage_manifest(
    run_id: str,
    run_key: str,
    dag_id: str,
) -> dict:
    """Create the initial lineage manifest for one pipeline run."""

    return {
        "run_id": run_id,
        "run_key": run_key,
        "dag_id": dag_id,
        "started_at": utc_now(),
        "updated_at": utc_now(),
        "pipeline_status": "RUNNING",
        "stages": {},
        "schema_versions": [],
        "record_counts": {},
    }


def update_lineage_stage(
    manifest: dict,
    stage_name: str,
    status: str,
    output_path: str | None = None,
    record_count: int | None = None,
    metadata: dict | None = None,
) -> dict:
    """Record the status and output metadata of a pipeline stage."""

    stage = {
        "status": status,
        "updated_at": utc_now(),
    }

    if output_path is not None:
        stage["output_path"] = output_path

    if record_count is not None:
        stage["record_count"] = record_count

    if metadata:
        stage["metadata"] = metadata

    manifest["stages"][stage_name] = stage
    manifest["updated_at"] = utc_now()

    return manifest


def save_lineage_manifest(
    manifest: dict,
    output_file: str | Path,
) -> None:
    """Persist the lineage manifest as formatted JSON."""

    path = Path(output_file)
    path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = path.with_suffix(path.suffix + ".tmp")

    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(manifest, file, indent=4, ensure_ascii=False)

    temporary_path.replace(path)


def load_lineage_manifest(input_file: str | Path) -> dict:
    """Load an existing lineage manifest."""

    path = Path(input_file)

    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def update_schema_versions(
    manifest: dict,
    versions: list[str],
) -> None:
    """Store the distinct schema versions observed in a batch."""

    manifest["schema_versions"] = sorted(set(versions))
    manifest["updated_at"] = utc_now()
