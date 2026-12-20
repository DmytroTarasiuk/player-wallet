import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from wallet.admin import backup, reconcile_ggr, reconcile_ledger
from wallet.events import handle_message, pending_events, project, publish_pending
from wallet.http import RateLimiter, WalletHandler
from wallet.observability import render_metrics
from wallet.service import Wallet

from test_wallet import MemoryRequest
from types import SimpleNamespace


class OperationsTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.time = datetime(2026, 12, 20, tzinfo=timezone.utc)
        self.wallet = Wallet(self.directory / "live.sqlite3", clock=lambda: self.time)
        self.wallet.initialize()
        self.player, self.session = self.wallet.new_session()

    def fund_and_stake(self):
        deposit, _ = self.wallet.create_deposit(self.player, str(uuid4()), 1000)
        self.wallet.confirm_deposit(deposit["id"], 1000)
        self.wallet.place_round(self.player, str(uuid4()), 400)

    def test_backup_copies_live_wal_and_can_resume_reporting(self):
        self.fund_and_stake()
        events = pending_events(self.wallet)
        project(self.wallet, events[-1])
        dest = self.directory / "wallet.backup"
        backup(self.wallet, dest)
        restored = Wallet(dest, clock=lambda: self.time)
        self.assertEqual(restored.overview(self.player), self.wallet.overview(self.player))
        self.assertEqual(restored.overview(self.player)["ggr"], 400)
        self.assertEqual(reconcile_ledger(restored)["balanceMismatches"], 0)
        self.assertEqual(reconcile_ggr(restored), {
            "ggrMismatches": 0, "unappliedEvents": 0, "unexpectedAppliedEvents": 0,
        })
        published = []
        self.assertEqual(publish_pending(restored, published.append), 2)
        for event in published:
            self.assertFalse(project(restored, event))
        self.assertEqual(restored.overview(self.player)["ggr"], 400)
        self.assertEqual(dest.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(FileExistsError):
            backup(self.wallet, dest)
        self.assertEqual(len(pending_events(self.wallet)), 2)

    def test_reconciliation_detects_backlog_and_projection_drift(self):
        self.fund_and_stake()
        self.assertEqual(reconcile_ggr(self.wallet)["unappliedEvents"], 1)
        project(self.wallet, pending_events(self.wallet)[-1])
        with self.wallet.transaction() as db:
            db.execute("UPDATE daily_ggr SET cents = cents + 1")
            db.execute("DELETE FROM outbox WHERE event_id = 1")
        self.assertEqual(reconcile_ggr(self.wallet)["ggrMismatches"], 1)
        self.assertEqual(reconcile_ledger(self.wallet)["missingOutboxEntries"], 1)

    def test_metrics_and_correlation_from_http_to_outbox(self):
        server = SimpleNamespace(wallet=self.wallet, limiter=RateLimiter(), demo=True, secure_cookie=False)
        correlation = str(uuid4())
        deposit, _ = self.wallet.create_deposit(self.player, str(uuid4()), 1000)
        server.psp_secret = b"test-secret"
        body = json.dumps({"depositId": deposit["id"], "amountCents": 1000}).encode()
        raw = (
            "POST /demo/psp HTTP/1.0\r\n" + f"X-Correlation-ID: {correlation}\r\n" +
            f"Cookie: wallet_session={self.session}\r\n" + "Content-Type: application/json\r\n" +
            f"Content-Length: {len(body)}\r\n\r\n"
        ).encode() + body
        request = MemoryRequest(raw)
        WalletHandler(request, ("127.0.0.1", 0), server)
        self.assertIn(f"X-Correlation-ID: {correlation}".encode(), request.output.getvalue())
        self.assertEqual(pending_events(self.wallet)[0]["correlation_id"], correlation)

        self.time += timedelta(seconds=42)
        metrics = render_metrics(self.wallet)
        self.assertIn("wallet_outbox_pending_events 1\n", metrics)
        self.assertIn("wallet_outbox_oldest_pending_age_seconds 42\n", metrics)
        self.assertIn("wallet_ggr_consumer_lag_sample_available 0\n", metrics)
        with self.wallet.transaction() as db:
            db.execute("INSERT INTO reporting_metrics VALUES (1, 3, ?)", (self.time.isoformat(),))
        self.assertIn("wallet_ggr_consumer_lag_messages 3\n", render_metrics(self.wallet))
        self.time += timedelta(seconds=31)
        self.assertIn("wallet_ggr_consumer_lag_sample_available 0\n", render_metrics(self.wallet))

    def test_offset_commit_failure_replays_without_double_counting(self):
        self.fund_and_stake()
        event = pending_events(self.wallet)[-1]
        message = SimpleNamespace(error=lambda: None, value=lambda: json.dumps(event).encode())
        attempts = []

        def commit(**_options):
            attempts.append(1)
            return [SimpleNamespace(error="lost response" if len(attempts) == 1 else None)]

        consumer = SimpleNamespace(commit=commit)
        with self.assertLogs(level="ERROR"), self.assertRaises(RuntimeError):
            handle_message(self.wallet, consumer, message)
        handle_message(self.wallet, consumer, message)
        self.assertEqual(self.wallet.overview(self.player)["ggr"], 400)
        self.assertEqual(len(attempts), 2)

    def test_initialize_migrates_existing_ledger_without_rewriting_rows(self):
        path = self.directory / "previous.sqlite3"
        db = sqlite3.connect(path)
        db.executescript(Path("wallet/schema.sql").read_text())
        db.execute("INSERT INTO players VALUES ('p', 'hash', '2027-01-01')")
        db.execute(
            """INSERT INTO ledger(player_id,type,bucket,amount,balance_after,reference,timestamp)
               VALUES ('p', 'DEPOSIT', 'real', 10, 10, 'ref', '2026-12-20')"""
        )
        db.commit()
        db.close()
        migrated = Wallet(path)
        migrated.initialize()
        migrated.initialize()
        event = pending_events(migrated)[0]
        self.assertEqual((event["amount"], event["balance_after"], event["correlation_id"]), (10, 10, None))


if __name__ == "__main__":
    unittest.main()
