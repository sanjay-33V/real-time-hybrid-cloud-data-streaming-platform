import logging
from pathlib import Path

import yaml

BASE_DIR = Path(__file__).resolve().parent.parent
CONFIG_FILE = BASE_DIR / "config" / "app_config.yaml"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def main():
    logger.info("Starting project health check")

    if not CONFIG_FILE.exists():
        raise FileNotFoundError(f"Missing configuration: {CONFIG_FILE}")

    with CONFIG_FILE.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    project = config["project"]
    architecture = config["architecture"]

    assert architecture["data_engineering_percentage"] == 70
    assert architecture["cloud_engineering_percentage"] == 30

    logger.info("Project: %s", project["name"])
    logger.info("Environment: %s", project["environment"])
    logger.info("Data Engineering: 70%%")
    logger.info("Cloud Engineering: 30%%")
    logger.info("Configuration loaded successfully")

    print("\nPROJECT FOUNDATION: HEALTHY")


if __name__ == "__main__":
    main()
