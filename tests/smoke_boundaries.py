"""Crash real workers at Kafka commit boundaries on a disposable Compose stack."""

import http.cookiejar
import json
import subprocess
import time
import urllib.request
from uuid import uuid4

HOOK_DRIVER = """
import os, sys
from wallet.events import consume, relay
from wallet.service import Wallet

def crash(event):
    os._exit(86)

common = (Wallet(os.environ['WALLET_DB']), os.environ['KAFKA_BROKERS'], os.environ['KAFKA_TOPIC'])
if sys.argv[1] == 'relay':
    relay(*common, after_ack=crash)
else:
    consume(*common, after_projection=crash)
"""

PROBE = """
import json, os, sys, time
from confluent_kafka import Consumer, TopicPartition
topic = os.environ['KAFKA_TOPIC']
consumer = Consumer({'bootstrap.servers': os.environ['KAFKA_BROKERS'], 'group.id': 'wallet-ggr-v1',
                     'enable.auto.commit': False, 'enable.auto.offset.store': False})
try:
    ids = consumer.list_topics(topic, timeout=5).topics[topic].partitions
    partitions = [TopicPartition(topic, p) for p in ids]
    bounds = {p.partition: consumer.get_watermark_offsets(p, timeout=5) for p in partitions}
    committed = {p.partition: p.offset for p in consumer.committed(partitions, timeout=5)}
    active = {p: (low, high) for p, (low, high) in bounds.items() if low < high}
    consumer.assign([TopicPartition(topic, p, low) for p, (low, _) in active.items()])
    remaining = set(active)
    offsets = []
    deadline = time.monotonic() + 15
    while remaining and time.monotonic() < deadline:
        record = consumer.poll(1)
        if record is None:
            continue
        if record.error():
            raise RuntimeError(record.error())
        if json.loads(record.value()).get('correlation_id') == sys.argv[1]:
            offsets.append([record.partition(), record.offset(), committed[record.partition()]])
        if record.offset() + 1 >= active[record.partition()][1]:
            remaining.discard(record.partition())
    assert not remaining, remaining
    print(json.dumps(offsets))
finally:
    consumer.close()
"""


def compose(*args, expected=0, capture=False):
    result = subprocess.run(["docker", "compose", *args], timeout=100, text=True,
                            stdout=subprocess.PIPE if capture else None)
    if result.returncode != expected:
        raise RuntimeError(f"Compose returned {result.returncode}, expected {expected}")
    return result.stdout


def eventually(check, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(1)
    raise AssertionError("Condition did not converge")


def main():
    client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def call(path, body=None, headers=None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request("http://127.0.0.1:8080" + path, data,
                                         {"Content-Type": "application/json", **(headers or {})})
        with client.open(request, timeout=10) as response:
            payload = response.read().decode()
            return payload if path == "/metrics" else json.loads(payload)

    def gauge(name):
        return next(line.split()[-1] for line in call("/metrics").splitlines() if line.startswith(name + " "))

    def probe(correlation):
        output = compose("exec", "-T", "api", "python", "-c", PROBE, correlation, capture=True)
        return json.loads(output)

    call("/session", {})
    deposit = call("/deposits", {"amountCents": 1000}, {"Idempotency-Key": str(uuid4())})
    call("/demo/psp", {"depositId": deposit["id"], "amountCents": 1000})
    eventually(lambda: gauge("wallet_outbox_pending_events") == "0")
    eventually(lambda: gauge("wallet_ggr_consumer_lag_sample_available") == "1"
               and gauge("wallet_ggr_consumer_lag_messages") == "0")

    compose("stop", "relay", "reporting")
    try:
        correlation = str(uuid4())
        round_id = str(uuid4())
        call("/rounds", {"roundId": round_id, "stakeCents": 400}, {"X-Correlation-ID": correlation})
        assert gauge("wallet_outbox_pending_events") == "1"
        eventually(lambda: int(gauge("wallet_outbox_oldest_pending_age_seconds")) > 0)

        compose("run", "--rm", "--no-deps", "-T", "relay", "python", "-c", HOOK_DRIVER, "relay", expected=86)
        assert gauge("wallet_outbox_pending_events") == "1"
        assert len(probe(correlation)) == 1

        compose("start", "relay")
        eventually(lambda: gauge("wallet_outbox_pending_events") == "0")
        copies = probe(correlation)
        assert len(copies) == 2, copies

        compose("run", "--rm", "--no-deps", "-T", "reporting", "python", "-c", HOOK_DRIVER, "consume", expected=86)
        assert call("/wallet")["ggr"] == "400"
        for _, record_offset, committed_offset in probe(correlation):
            assert committed_offset <= record_offset

        compose("start", "reporting")
        call(f"/demo/rounds/{round_id}/settle", {"winCents": 100})
        eventually(lambda: call("/wallet")["ggr"] == "300")
        for _, record_offset, committed_offset in probe(correlation):
            assert committed_offset > record_offset
    finally:
        compose("start", "relay", "reporting")
    print("Kafka ack replay and offset replay both passed")


if __name__ == "__main__":
    main()
