"""Exercise the running Compose stack, including optional Kafka outage recovery."""

import argparse
import http.cookiejar
import json
import subprocess
import time
import urllib.error
import urllib.request
from uuid import uuid4


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--kafka-outage", action="store_true")
    args = parser.parse_args()
    client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def call(path, data=None, headers=None):
        body = json.dumps(data).encode() if data is not None else None
        request = urllib.request.Request(
            args.url.rstrip("/") + path, body, {"Content-Type": "application/json", **(headers or {})},
        )
        with client.open(request, timeout=10) as response:
            if path == "/":
                return response.read().decode()
            return json.load(response)

    def await_ggr(value):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                if call("/wallet")["ggr"] == str(value):
                    return
            except (urllib.error.URLError, ConnectionError, TimeoutError):
                pass
            time.sleep(1)
        raise AssertionError(f"GGR did not converge to {value} cents")

    def compose(*command):
        subprocess.run(["docker", "compose", *command], check=True)

    def round_id():
        return str(uuid4())

    assert "Wallet overview" in call("/")
    assert call("/session", {})["demo"]

    if args.kafka_outage:
        compose("stop", "kafka")
    try:
        deposit = call("/deposits", {"amountCents": 2000}, {"Idempotency-Key": round_id()})
        assert deposit["status"] == "PENDING"
        assert call("/demo/psp", {"depositId": deposit["id"], "amountCents": 2000})["status"] == "COMPLETED"
        bet = call("/rounds", {"roundId": round_id(), "stakeCents": 500})
        call(f"/demo/rounds/{bet['id']}/settle", {"winCents": 250})
        wallet = call("/wallet")
        assert (wallet["real"], wallet["bonusBalance"], wallet["bonus"]["wagered"]) == ("1750", "2000", "500")
        if args.kafka_outage:
            assert wallet["ggr"] == "0"
            compose("restart", "api", "relay")
    finally:
        if args.kafka_outage:
            compose("start", "kafka")

    await_ggr(250)
    bet = call("/rounds", {"roundId": round_id(), "stakeCents": 300})
    await_ggr(550)
    call(f"/demo/rounds/{bet['id']}/cancel", {})
    await_ggr(250)
    assert call("/wallet")["real"] == "1750"
    history = call("/transactions?limit=2")
    assert len(history["items"]) == 2 and history["nextCursor"]
    print("Compose smoke passed")


if __name__ == "__main__":
    main()
