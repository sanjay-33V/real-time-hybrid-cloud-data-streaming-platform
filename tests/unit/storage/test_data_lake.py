import json

import pytest

from src.storage.data_lake import (
    get_layer_path,
    read_jsonl,
    write_gold_json,
    write_jsonl,
)


def test_write_and_read_jsonl(tmp_path):
    output = tmp_path / "transactions.jsonl"
    records = [
        {"event_id": "event-1", "amount": 100},
        {"event_id": "event-2", "amount": 200},
    ]

    written = write_jsonl(records, output)
    result = read_jsonl(output)

    assert written == 2
    assert result == records


def test_read_missing_file_returns_empty_list(tmp_path):
    assert read_jsonl(tmp_path / "missing.jsonl") == []


def test_read_invalid_json_raises_error(tmp_path):
    output = tmp_path / "invalid.jsonl"
    output.write_text("{invalid json}\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Invalid JSON"):
        read_jsonl(output)


def test_read_non_object_json_raises_type_error(tmp_path):
    output = tmp_path / "invalid_record.jsonl"
    output.write_text('"not an object"\n', encoding="utf-8")

    with pytest.raises(TypeError, match="Expected JSON object"):
        read_jsonl(output)


def test_write_gold_json(tmp_path):
    output = tmp_path / "summary.json"
    summary = {"total_transactions": 10, "total_amount": 5000}

    write_gold_json(summary, output)

    assert json.loads(output.read_text(encoding="utf-8")) == summary


def test_get_layer_path():
    path = get_layer_path("bronze", "transactions.jsonl")

    assert path.name == "transactions.jsonl"
    assert path.parent.name == "bronze"


def test_get_layer_path_rejects_invalid_layer():
    with pytest.raises(ValueError, match="Unsupported"):
        get_layer_path("platinum", "transactions.jsonl")


def test_get_layer_path_rejects_directory_traversal():
    with pytest.raises(ValueError, match="Filename"):
        get_layer_path("bronze", "../outside.jsonl")
