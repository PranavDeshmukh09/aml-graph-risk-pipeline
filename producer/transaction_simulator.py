"""Real-time banking transaction simulator publishing AML test streams to Kafka."""

import argparse
import json
import logging
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from confluent_kafka import KafkaException, Producer

from config import ProducerConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("aml.transaction_simulator")


class TransactionSimulator:
    """Generates normal banking traffic and synthetic AML typologies for Kafka."""

    def __init__(self, config: ProducerConfig) -> None:
        self.config = config
        self._running = True
        self._delivered_count = 0
        self._failed_count = 0
        self._accounts = list(config.account_countries.keys())
        self._producer = Producer(
            {
                "bootstrap.servers": config.bootstrap_servers,
                "acks": config.acks,
                "linger.ms": config.linger_ms,
                "compression.type": config.compression_type,
                "enable.idempotence": True,
                "retries": 5,
            }
        )

    def stop(self) -> None:
        """Signal the simulator loop to terminate cleanly."""
        self._running = False

    def _delivery_callback(self, err: Optional[Any], msg: Any) -> None:
        if err is not None:
            self._failed_count += 1
            logger.error("Kafka delivery failed for topic %s: %s", msg.topic(), err)
        else:
            self._delivered_count += 1

    @staticmethod
    def _utc_iso_now() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    def _build_event(
        self,
        source_account_id: str,
        target_account_id: str,
        amount: float,
        channel: str,
        pattern_label: str,
    ) -> Dict[str, Any]:
        return {
            "transaction_id": f"TX-{uuid.uuid4().hex[:16].upper()}",
            "source_account_id": source_account_id,
            "target_account_id": target_account_id,
            "amount": round(amount, 2),
            "currency": "USD",
            "channel": channel,
            "country_code": self.config.account_countries.get(source_account_id, "US"),
            "event_timestamp": self._utc_iso_now(),
            "pattern_label": pattern_label,
        }

    def generate_normal_transaction(self) -> List[Dict[str, Any]]:
        """Generate a single legitimate baseline transfer."""
        src, dst = random.sample(self._accounts, 2)
        amount = random.uniform(45.0, 4200.0)
        channel = random.choice(["ACH", "INTERNAL_TRANSFER", "WIRE"])
        return [self._build_event(src, dst, amount, channel, "NORMAL")]

    def generate_structuring_burst(self) -> List[Dict[str, Any]]:
        """Generate split deposits below the $10,000 reporting threshold."""
        src = random.choice(self._accounts)
        targets = random.sample([a for a in self._accounts if a != src], 4)
        upper = self.config.structuring_threshold - 50.0
        lower = self.config.structuring_threshold * 0.85
        events = []
        for dst in targets:
            amount = random.uniform(lower, upper)
            events.append(
                self._build_event(src, dst, amount, "CASH_DEPOSIT", "STRUCTURING")
            )
        return events

    def generate_velocity_spike(self) -> List[Dict[str, Any]]:
        """Generate a high-frequency burst of outbound transfers from one account."""
        src = random.choice(self._accounts)
        peers = [a for a in self._accounts if a != src]
        events = []
        for _ in range(9):
            dst = random.choice(peers)
            amount = random.uniform(2800.0, 6500.0)
            events.append(self._build_event(src, dst, amount, "WIRE", "VELOCITY_SPIKE"))
        return events

    def generate_layering_ring(self) -> List[Dict[str, Any]]:
        """Generate a circular multi-hop transfer ring across offshore accounts."""
        ring = list(self.config.ring_accounts)
        hop_count = random.randint(3, len(ring))
        cycle_nodes = random.sample(ring, hop_count)
        amount = random.uniform(25000.0, 85000.0)
        events = []
        for idx in range(hop_count):
            src = cycle_nodes[idx]
            dst = cycle_nodes[(idx + 1) % hop_count]
            events.append(self._build_event(src, dst, amount, "SWIFT", "LAYERING_RING"))
            amount *= random.uniform(0.96, 0.99)
        return events

    def _publish_event(self, event: Dict[str, Any]) -> None:
        payload = json.dumps(event).encode("utf-8")
        key = event["source_account_id"].encode("utf-8")
        while True:
            try:
                self._producer.produce(
                    topic=self.config.raw_topic,
                    key=key,
                    value=payload,
                    on_delivery=self._delivery_callback,
                )
                self._producer.poll(0)
                break
            except BufferError:
                self._producer.poll(0.1)

    def next_batch(self, anomaly_ratio: float) -> List[Dict[str, Any]]:
        """Select the next transaction batch according to the configured anomaly rate."""
        if random.random() >= anomaly_ratio:
            return self.generate_normal_transaction()
        generator = random.choice(
            [
                self.generate_structuring_burst,
                self.generate_velocity_spike,
                self.generate_layering_ring,
            ]
        )
        return generator()

    def run(self, max_events: Optional[int] = None, anomaly_ratio: float = 0.15) -> None:
        """Stream simulated transactions until stopped or max_events is reached."""
        emitted = 0
        interval = 1.0 / max(self.config.events_per_second, 0.1)
        logger.info(
            "Starting simulator -> brokers=%s topic=%s rate=%.2f eps anomaly_ratio=%.2f",
            self.config.bootstrap_servers,
            self.config.raw_topic,
            self.config.events_per_second,
            anomaly_ratio,
        )

        try:
            while self._running:
                batch = self.next_batch(anomaly_ratio)
                for event in batch:
                    if not self._running or (max_events is not None and emitted >= max_events):
                        break
                    self._publish_event(event)
                    emitted += 1
                    if emitted % 100 == 0:
                        logger.info(
                            "Emitted=%d delivered=%d failed=%d",
                            emitted,
                            self._delivered_count,
                            self._failed_count,
                        )
                if max_events is not None and emitted >= max_events:
                    break
                time.sleep(interval)
        except KafkaException as exc:
            logger.error("Kafka producer error: %s", exc)
            raise
        finally:
            remaining = self._producer.flush(10.0)
            logger.info(
                "Simulator stopped. Total emitted=%d delivered=%d failed=%d unflushed=%d",
                emitted,
                self._delivered_count,
                self._failed_count,
                remaining,
            )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Simulate banking transactions and AML typologies into Kafka."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help="Override Kafka bootstrap servers (default from KAFKA_BOOTSTRAP_SERVERS).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="Target batches per second (default from SIMULATOR_EVENTS_PER_SEC).",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Stop after publishing N individual transactions.",
    )
    parser.add_argument(
        "--anomaly-ratio",
        type=float,
        default=0.15,
        help="Probability [0.0, 1.0] of generating an AML pattern batch.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    base_cfg = ProducerConfig()
    cfg = ProducerConfig(
        bootstrap_servers=args.bootstrap_servers or base_cfg.bootstrap_servers,
        events_per_second=args.rate if args.rate is not None else base_cfg.events_per_second,
    )
    simulator = TransactionSimulator(cfg)

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %d; flushing producer.", signum)
        simulator.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    simulator.run(max_events=args.max_events, anomaly_ratio=args.anomaly_ratio)
    return 0


if __name__ == "__main__":
    sys.exit(main())
