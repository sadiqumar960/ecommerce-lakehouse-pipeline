from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import sys
import time

from confluent_kafka import Producer

from src.producer.events import generate_order_and_payment

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("ecommerce-producer")

_RUNNING = True


def _handle_sigint(signum: int, frame: object) -> None:
    global _RUNNING
    logger.info("Shutdown signal received (%s); flushing remaining events...", signum)
    _RUNNING = False


def build_producer(bootstrap_servers: str, client_id: str) -> Producer:
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": client_id,
        "acks": "all",
        "retries": 5,
        "linger.ms": 20,
    }
    return Producer(conf)


def delivery_callback(err: object, msg: object) -> None:
    if err is not None:
        logger.error("Delivery failed: %s", err)
    else:
        logger.debug(
            "Delivered to %s [partition %s] @ offset %s",
            msg.topic(),  # type: ignore[attr-defined]
            msg.partition(),  # type: ignore[attr-defined]
            msg.offset(),  # type: ignore[attr-defined]
        )


def publish_json(producer: Producer, topic: str, key: str, payload: dict) -> None:
    encoded_value = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    encoded_key = key.encode("utf-8")

    while True:
        try:
            producer.produce(
                topic=topic,
                key=encoded_key,
                value=encoded_value,
                callback=delivery_callback,
            )
            break
        except BufferError:
            producer.poll(0.2)

    producer.poll(0)


def run_producer(
    bootstrap_servers: str,
    client_id: str,
    orders_topic: str,
    payments_topic: str,
    interval_sec: float,
    count: int | None,
    duplicate_rate: float,
    seed: int | None,
) -> None:
    rng = random.Random(seed)
    producer = build_producer(bootstrap_servers=bootstrap_servers, client_id=client_id)
    recent_orders: list[tuple[dict, dict]] = []
    published_batches = 0

    logger.info(
        "Starting producer -> broker=%s, orders_topic=%s, payments_topic=%s",
        bootstrap_servers,
        orders_topic,
        payments_topic,
    )

    try:
        while _RUNNING and (count is None or published_batches < count):
            if recent_orders and rng.random() < duplicate_rate:
                order_dict, payment_dict = rng.choice(recent_orders)
                logger.info("Replaying duplicate event pair for order_id=%s", order_dict["order_id"])
            else:
                order, payment = generate_order_and_payment(rng=rng)
                order_dict, payment_dict = order.to_dict(), payment.to_dict()
                recent_orders.append((order_dict, payment_dict))
                if len(recent_orders) > 200:
                    recent_orders.pop(0)

            publish_json(producer, orders_topic, key=order_dict["order_id"], payload=order_dict)
            publish_json(producer, payments_topic, key=payment_dict["order_id"], payload=payment_dict)

            published_batches += 1
            if published_batches % 25 == 0:
                logger.info("Published %d order/payment event pairs", published_batches)

            if count is None or published_batches < count:
                time.sleep(interval_sec)
    finally:
        remaining = producer.flush(timeout=15.0)
        if remaining > 0:
            logger.warning("%d messages were still in queue after flush timeout", remaining)
        logger.info("Producer stopped cleanly. Total pairs sent: %d", published_batches)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="E-commerce Kafka event producer")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument(
        "--client-id",
        default=os.getenv("KAFKA_CLIENT_ID", "ecommerce-event-producer"),
    )
    parser.add_argument(
        "--orders-topic",
        default=os.getenv("KAFKA_ORDERS_TOPIC", "ecommerce.orders.v1"),
    )
    parser.add_argument(
        "--payments-topic",
        default=os.getenv("KAFKA_PAYMENTS_TOPIC", "ecommerce.payments.v1"),
    )
    parser.add_argument("--interval", type=float, default=0.5, help="Seconds between events")
    parser.add_argument("--count", type=int, default=None, help="Number of event pairs to emit")
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=0.05,
        help="Probability (0.0-1.0) of replaying a recent order/payment pair",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    return parser.parse_args()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, _handle_sigint)
    signal.signal(signal.SIGTERM, _handle_sigint)
    args = parse_args()
    if not (0.0 <= args.duplicate_rate <= 1.0):
        logger.error("--duplicate-rate must be between 0.0 and 1.0")
        sys.exit(1)

    run_producer(
        bootstrap_servers=args.bootstrap_servers,
        client_id=args.client_id,
        orders_topic=args.orders_topic,
        payments_topic=args.payments_topic,
        interval_sec=args.interval,
        count=args.count,
        duplicate_rate=args.duplicate_rate,
        seed=args.seed,
    )
