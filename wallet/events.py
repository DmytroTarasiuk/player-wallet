"""Transactional outbox and idempotent GGR projection."""

import argparse
import json
import logging
import os
import time
from datetime import date

from .service import Wallet, timestamp

GGR_TYPES = {"STAKE", "WIN", "CANCEL"}


def pending_events(wallet, limit=100):
    with wallet.connection() as db:
        rows = db.execute(
            """SELECT o.delivery_id AS eventId, l.*
               FROM outbox o JOIN ledger l ON l.id = o.event_id
               WHERE o.published_at IS NULL ORDER BY o.event_id LIMIT ?""",
            (limit,),
        ).fetchall()
        return [dict(row) | {"version": 1} for row in rows]


def publish_pending(wallet, publish, limit=100, *, after_ack=None):
    events = pending_events(wallet, limit)
    for event in events:
        # A crash after broker acknowledgement can cause a repeat with the same eventId.
        publish(event)
        if after_ack is not None:
            after_ack(event)
        with wallet.transaction() as db:
            db.execute("UPDATE outbox SET published_at = ? WHERE event_id = ? AND published_at IS NULL",
                       (timestamp(wallet.clock()), event["id"]))
    return len(events)


def project(wallet, event):
    if event["version"] != 1:
        raise ValueError("Unsupported wallet event version")
    if event["bucket"] != "real" or event["type"] not in GGR_TYPES:
        return False

    day = event["report_day"]
    amount = event["amount"]
    if date.fromisoformat(day).isoformat() != day or type(amount) is not int:
        raise ValueError("Invalid GGR event")
    with wallet.transaction() as db:
        inserted = db.execute(
            "INSERT INTO applied_events VALUES (?) ON CONFLICT(event_id) DO NOTHING", (event["eventId"],),
        )
        if inserted.rowcount != 1:
            return False
        db.execute(
            """INSERT INTO daily_ggr VALUES (?, ?, ?)
               ON CONFLICT(player_id, day) DO UPDATE SET cents = cents + excluded.cents""",
            (event["player_id"], day, -amount),
        )
    return True


def relay(wallet, brokers, topic, *, after_ack=None):
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": brokers,
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 5_000,
    })

    def publish(event):
        delivery = []
        producer.produce(topic, key=event["player_id"], value=json.dumps(event).encode(),
                         on_delivery=lambda error, _message: delivery.append(error))
        if producer.flush(6) or not delivery or delivery[0] is not None:
            raise RuntimeError(
                f"Broker did not acknowledge event {event['eventId']} "
                f"correlation_id={event.get('correlation_id')}"
            )

    while True:
        try:
            if not publish_pending(wallet, publish, after_ack=after_ack):
                time.sleep(0.5)
        except Exception:
            logging.exception("Outbox publication failed. Events remain queued.")
            time.sleep(2)


def handle_message(wallet, consumer, message, *, after_projection=None):
    if message.error():
        raise RuntimeError(message.error())
    event = json.loads(message.value())
    try:
        applied = project(wallet, event)
        if applied and after_projection is not None:
            after_projection(event)
        # Replays after a failed offset commit are safe. Never skip forward on a failed projection.
        for offset in consumer.commit(message=message, asynchronous=False):
            if offset.error is not None:
                raise RuntimeError(offset.error)
    except Exception:
        logging.exception("Event processing failed event_id=%s correlation_id=%s",
                          event.get("eventId"), event.get("correlation_id"))
        raise


def sample_lag(wallet, consumer):
    assignment = consumer.assignment()
    if not assignment:
        return
    lag = 0
    for partition in consumer.committed(assignment, timeout=1):
        if partition.error is not None:
            raise RuntimeError(partition.error)
        low, high = consumer.get_watermark_offsets(partition, timeout=1)
        lag += max(0, high - max(low, partition.offset))
    with wallet.transaction() as db:
        db.execute(
            """INSERT INTO reporting_metrics VALUES (1, ?, ?)
               ON CONFLICT(id) DO UPDATE SET lag=excluded.lag, sampled_at=excluded.sampled_at""",
            (lag, timestamp(wallet.clock())),
        )


def consume(wallet, brokers, topic, *, after_projection=None):
    from confluent_kafka import Consumer

    while True:
        consumer = Consumer({
            "bootstrap.servers": brokers,
            "group.id": os.getenv("KAFKA_GROUP", "wallet-ggr-v1"),
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        })
        try:
            consumer.subscribe([topic])
            next_sample = 0
            while True:
                message = consumer.poll(1)
                if message is not None:
                    handle_message(wallet, consumer, message, after_projection=after_projection)
                if time.monotonic() >= next_sample:
                    next_sample = time.monotonic() + 10
                    try:
                        sample_lag(wallet, consumer)
                    except Exception:
                        logging.warning("Could not sample GGR consumer lag", exc_info=True)
        except Exception:
            logging.exception("GGR consumption failed. Restarting from the committed offset.")
            time.sleep(2)
        finally:
            consumer.close()


def expire(wallet):
    while True:
        try:
            if wallet.expire_due() == 0:
                time.sleep(1)
        except Exception:
            logging.exception("Bonus expiration sweep failed. Retrying.")
            time.sleep(2)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("worker", choices=("relay", "consume", "expire"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    wallet = Wallet(os.getenv("WALLET_DB", "wallet.sqlite3"))
    wallet.initialize()
    if args.worker == "expire":
        expire(wallet)
        return
    brokers = os.getenv("KAFKA_BROKERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "wallet.events.v1")
    {"relay": relay, "consume": consume}[args.worker](wallet, brokers, topic)


if __name__ == "__main__":
    main()
