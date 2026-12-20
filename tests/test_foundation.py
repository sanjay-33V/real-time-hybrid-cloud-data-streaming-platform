from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_project_configuration_exists():
    assert (ROOT / "config" / "app_config.yaml").exists()


def test_project_architecture():
    with open(ROOT / "config" / "app_config.yaml") as file:
        config = yaml.safe_load(file)

    architecture = config["architecture"]

    assert architecture["data_engineering_percentage"] == 70
    assert architecture["cloud_engineering_percentage"] == 30


def test_medallion_architecture():
    with open(ROOT / "config" / "app_config.yaml") as file:
        config = yaml.safe_load(file)

    layers = config["layers"]

    assert layers["bronze"] == "raw"
    assert layers["silver"] == "cleaned"
    assert layers["gold"] == "analytics_ready"
