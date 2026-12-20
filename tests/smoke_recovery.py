"""Restore a live SQLite snapshot into fresh Compose volumes and replay Kafka."""

import http.cookiejar
import json
import os
import subprocess
import time
import urllib.request
from uuid import uuid4

from smoke_boundaries import eventually

BACKUP = """
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import sys
from wallet.admin import backup
from wallet.service import Wallet

with TemporaryDirectory() as temp:
    path = Path(temp) / 'wallet.backup'
    backup(Wallet(os.environ['WALLET_DB']), path)
    sys.stdout.buffer.write(path.read_bytes())
"""

RESTORE = """
from pathlib import Path
import os
import sqlite3
import sys

path = Path(os.environ['WALLET_DB'])
with path.open('xb') as destination:
    destination.write(sys.stdin.buffer.read())
with sqlite3.connect(path) as db:
    assert db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    db.execute('UPDATE outbox SET published_at=NULL')
    db.execute('DELETE FROM reporting_metrics')
"""


def main():
    source_url = os.getenv("WALLET_URL", "http://127.0.0.1:8080")
    restore_port = os.getenv("WALLET_RECOVERY_PORT", "18081")
    restore_url = f"http://127.0.0.1:{restore_port}"
    project = f"wallet-drill-{uuid4().hex[:8]}"
    client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def call(url, path, body=None, headers=None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(url + path, data, {"Content-Type": "application/json", **(headers or {})})
        with client.open(request, timeout=10) as response:
            payload = response.read()
            return payload.decode() if path == "/metrics" else json.loads(payload)

    def target(*args, **kwargs):
        return subprocess.run(["docker", "compose", "-p", project, *args], check=True, timeout=240,
                              env={**os.environ, "WALLET_PORT": restore_port}, **kwargs)

    call(source_url, "/session", {})
    deposit = call(source_url, "/deposits", {"amountCents": 1000}, {"Idempotency-Key": str(uuid4())})
    call(source_url, "/demo/psp", {"depositId": deposit["id"], "amountCents": 1000})
    round_id = str(uuid4())
    call(source_url, "/rounds", {"roundId": round_id, "stakeCents": 400})
    call(source_url, f"/demo/rounds/{round_id}/settle", {"winCents": 150})
    eventually(lambda: call(source_url, "/wallet")["ggr"] == "250")
    baseline = call(source_url, "/wallet")
    snapshot = subprocess.run(
        ["docker", "compose", "exec", "-T", "api", "python", "-c", BACKUP],
        stdout=subprocess.PIPE, check=True, timeout=60,
    ).stdout

    try:
        target("create", "api")
        target("run", "--rm", "--no-deps", "-T", "api", "python", "-c", RESTORE, input=snapshot)
        target("up", "-d", "--wait", "--wait-timeout", "180")

        eventually(lambda: "wallet_outbox_pending_events 0\n" in call(restore_url, "/metrics"))
        drain_time = time.monotonic()

        def restored_stack_drained():
            elapsed = time.monotonic() - drain_time
            metrics = set(call(restore_url, "/metrics").splitlines())
            age = next((int(line.split()[-1]) for line in metrics
                        if line.startswith("wallet_ggr_consumer_lag_sample_age_seconds ")), None)
            if age is None or elapsed - age <= 1:
                return False
            return {"wallet_outbox_pending_events 0", "wallet_ggr_consumer_lag_sample_available 1",
                    "wallet_ggr_consumer_lag_messages 0"} <= metrics

        eventually(restored_stack_drained)
        restored = call(restore_url, "/wallet")
        assert restored == baseline, (restored, baseline)
        target("exec", "-T", "api", "python", "-m", "wallet.admin", "reconcile", "all")
        call(restore_url, "/rounds", {"roundId": str(uuid4()), "stakeCents": 100})
        eventually(lambda: call(restore_url, "/wallet")["ggr"] == "350")
        assert call(source_url, "/wallet") == baseline
        target("exec", "-T", "api", "python", "-m", "wallet.admin", "reconcile", "all")
        print("Backup restored, replay reconciled, and isolated writes verified")
    except Exception:
        target("logs", "--no-color")
        raise
    finally:
        target("down", "--volumes")


if __name__ == "__main__":
    main()
