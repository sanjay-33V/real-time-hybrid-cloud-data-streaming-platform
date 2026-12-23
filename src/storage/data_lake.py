import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = PROJECT_ROOT / "data"


def write_jsonl(
    records: list[dict],
    output_file: str | Path,
    append: bool = True,
) -> int:
    """Write transaction records to a JSONL file."""

    output_path = Path(output_file)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    mode = "a" if append else "w"
    count = 0

    with output_path.open(mode, encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
            count += 1

    return count


def read_jsonl(input_file: str | Path) -> list[dict]:
    """Read JSON objects from a JSONL file."""

    input_path = Path(input_file)

    if not input_path.exists():
        return []

    records = []

    with input_path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            if not line.strip():
                continue

            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"Invalid JSON at {input_path}:{line_number}"
                ) from error

            if not isinstance(record, dict):
                raise TypeError(
                    f"Expected JSON object at {input_path}:{line_number}"
                )

            records.append(record)

    return records


def write_gold_json(data: dict, output_file: str | Path) -> None:
    """Write an analytics summary as formatted JSON."""

    output_path = Path(output_file)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=4, ensure_ascii=False)


def get_layer_path(layer: str, filename: str) -> Path:
    """Return a path inside a supported data lake layer."""

    if layer not in {"bronze", "silver", "gold"}:
        raise ValueError(f"Unsupported data lake layer: {layer}")

    if Path(filename).name != filename:
        raise ValueError("Filename must not contain directory paths")

    return DATA_ROOT / layer / filename
