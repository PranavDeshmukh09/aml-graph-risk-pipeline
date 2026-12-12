"""Configuration settings for the AML Kafka transaction simulator."""

import os
from dataclasses import dataclass, field
from typing import Dict, List

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class ProducerConfig:
    """Immutable configuration loaded from environment variables."""

    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    raw_topic: str = os.getenv("KAFKA_RAW_TOPIC", "transactions.raw")
    dlq_topic: str = os.getenv("KAFKA_DLQ_TOPIC", "transactions.dlq")
    events_per_second: float = float(os.getenv("SIMULATOR_EVENTS_PER_SEC", "5.0"))
    structuring_threshold: float = float(os.getenv("AML_STRUCTURING_THRESHOLD", "10000.0"))
    acks: str = os.getenv("KAFKA_ACKS", "all")
    linger_ms: int = int(os.getenv("KAFKA_LINGER_MS", "20"))
    compression_type: str = os.getenv("KAFKA_COMPRESSION_TYPE", "lz4")

    account_countries: Dict[str, str] = field(
        default_factory=lambda: {
            "ACC-1001": "US",
            "ACC-1002": "CY",
            "ACC-1003": "PA",
            "ACC-1004": "US",
            "ACC-1005": "VG",
            "ACC-1006": "GB",
            "ACC-1007": "CH",
            "ACC-1008": "DE",
            "ACC-1009": "KY",
            "ACC-1010": "US",
            "ACC-1011": "SG",
            "ACC-1012": "HK",
            "ACC-1013": "US",
            "ACC-1014": "LU",
            "ACC-1015": "AE",
        }
    )

    channels: List[str] = field(
        default_factory=lambda: [
            "WIRE",
            "ACH",
            "CASH_DEPOSIT",
            "INTERNAL_TRANSFER",
            "SWIFT",
        ]
    )

    ring_accounts: List[str] = field(
        default_factory=lambda: [
            "ACC-1002",
            "ACC-1005",
            "ACC-1009",
            "ACC-1003",
            "ACC-1015",
        ]
    )
