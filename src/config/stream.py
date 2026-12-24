"""Settings for the live stream (config/stream.yaml), shared by the producer, consumer and gap filler."""

import os
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = PROJECT_ROOT / "config" / "stream.yaml"


def load_config(path=CONFIG_PATH):
    with open(path) as f:
        config = yaml.safe_load(f)

    # Inside Docker this points at the Kafka container; on your Mac it isn't set
    config["kafka"]["bootstrap_servers"] = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", config["kafka"]["bootstrap_servers"]
    )
    return config
