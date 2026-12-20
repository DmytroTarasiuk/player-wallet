import http.client
import io
import os
import json
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from wallet.events import pending_events, project, publish_pending
from wallet.http import RateLimiter, WalletHandler, WalletHTTPServer, signed_digest
from wallet.service import Wallet, split_win


class MemoryRequest:
    """Transport for exercising the real HTTP parser without binding a socket."""

    def __init__(self, request):
        self.input = io.BytesIO(request)
        self.output = io.BytesIO()

    def settimeout(self, _timeout):
        pass

    def makefile(self, _mode, _buffering):
        return self.input

    def sendall(self, data):
        self.output.write(data)


def uid():
    return str(uuid4())


class WalletTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.now = datetime(2026, 12, 20, 12, tzinfo=timezone.utc)
        self.wallet = Wallet(Path(directory.name) / "wallet.sqlite3", clock=lambda: self.now)
        self.wallet.initialize()
        self.player, token = self.wallet.new_session()
        self.cookie = f"wallet_session={token}"
        self.secret = b"psp-integration-test-secret-0123456789"
        self.game = b"game-integration-test-token-0123456789"
        self.socket_http = os.getenv("WALLET_TEST_TCP") == "1"
        if not self.socket_http:
            from types import SimpleNamespace

            self.server = SimpleNamespace(
                wallet=self.wallet, psp_secret=self.secret, game_token=self.game,
                demo=True, secure_cookie=False, limiter=RateLimiter(),
            )
            return
        self.server = WalletHTTPServer(
            ("127.0.0.1", 0), self.wallet, psp_secret=self.secret, game_token=self.game, demo=True,
        )
        self.addCleanup(self.server.server_close)
        thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": .025}, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(self.server.shutdown)

    def call(self, path, data=None, *, raw=None, headers=None, cookie=True):
        request_headers = {"Content-Type": "application/json"}
        if cookie:
            request_headers["Cookie"] = self.cookie
        request_headers.update(headers or {})
        if data is not None:
            raw = json.dumps(data).encode()
        method = "POST" if raw is not None else "GET"
        if not self.socket_http:
            if raw is not None:
                request_headers["Content-Length"] = str(len(raw))
            wire = f"{method} {path} HTTP/1.0\r\n" + "".join(
                f"{key}: {value}\r\n" for key, value in request_headers.items()
            )
            request = MemoryRequest((wire + "\r\n").encode() + (raw or b""))
            WalletHandler(request, ("127.0.0.1", 0), self.server)
            head, body = request.output.getvalue().split(b"\r\n\r\n", 1)
            return int(head.split(b" ", 2)[1]), json.loads(body)
        with_connection = http.client.HTTPConnection(*self.server.server_address, timeout=8)
        try:
            with_connection.request(method, path, raw, request_headers)
            response = with_connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            with_connection.close()

    def deposit(self, amount):
        deposit, _ = self.wallet.create_deposit(self.player, uid(), amount)
        self.wallet.confirm_deposit(deposit["id"], amount)
        return deposit

    def play(self, stake):
        round_id = uid()
        response, created = self.wallet.place_round(self.player, round_id, stake)
        self.assertTrue(created)
        return response

    def balances(self):
        wallet = self.wallet.overview(self.player)
        history = self.wallet.history(self.player, 2**63 - 1, 1000)["items"]
        for bucket, key in (("real", "real"), ("bonus", "bonusBalance")):
            running = 0
            for event in reversed(history):
                if event["bucket"] == bucket:
                    running += event["amount"]
                    self.assertEqual(event["balance_after"], running)
            self.assertEqual(wallet[key], running)
        return wallet["real"], wallet["bonusBalance"]

    def mixed_stake(self):
        self.deposit(2000)
        for _ in range(3):
            self.wallet.finish_round(self.play(500)["id"], "settle", 0)
        self.wallet.finish_round(self.play(400)["id"], "settle", 0)
        return self.play(300)

    def test_real_and_bonus_stake_allocation(self):
        self.deposit(2000)
        self.assertEqual(self.call("/rounds", {"roundId": uid(), "stakeCents": 501})[0], 422)
        for _ in range(4):
            bet = self.play(500)
            self.assertEqual((bet["real_stake"], bet["bonus_stake"]), (500, 0))
        bet = self.play(300)
        self.assertEqual((bet["real_stake"], bet["bonus_stake"]), (0, 300))
        self.assertEqual(self.balances(), (0, 1700))

    def test_proportional_win_rounds_exactly_and_keeps_remainder(self):
        bet = self.mixed_stake()
        self.assertEqual((bet["real_stake"], bet["bonus_stake"]), (100, 200))
        self.assertEqual(self.balances(), (0, 1800))
        self.assertEqual(split_win(1, 1, 1), (1, 0))
        self.assertEqual(split_win(1, 0, 1), (0, 1))
        self.assertEqual(split_win(1, 1, 0), (1, 0))
        provider = {"Authorization": f"Bearer {self.game.decode()}"}
        path = f"/rounds/{bet['id']}/settle"
        self.assertEqual(self.call(path, {"winCents": 101})[0], 401)
        self.assertEqual(self.call(path, {"winCents": 101}, headers=provider, cookie=False)[0], 200)
        self.assertEqual(self.call(path, {"winCents": 101}, headers=provider, cookie=False)[0], 200)
        self.assertEqual(self.call(path, {"winCents": 102}, headers=provider, cookie=False)[0], 409)
        self.assertEqual(self.balances(), (34, 1867))

    def test_duplicate_payment_callbacks_and_raw_signature(self):
        key = uid()
        headers = {"Idempotency-Key": key}
        status, deposit = self.call("/deposits", {"amountCents": 2500}, headers=headers)
        self.assertEqual(status, 201)
        self.assertEqual(self.call("/deposits", {"amountCents": 2600}, headers=headers)[0], 409)
        raw = json.dumps({"depositId": deposit["id"], "amountCents": 2500,
                          "currency": "EUR", "status": "COMPLETED"}, indent=2).encode()
        signature = {"X-Signature": signed_digest(self.secret, raw).hex()}
        self.assertEqual(self.call("/psp/callbacks", raw=raw + b"\n", headers=signature, cookie=False)[0], 401)
        self.assertEqual(self.call("/psp/callbacks", raw=b"malformed", cookie=False)[0], 401)
        barrier = threading.Barrier(2)

        def callback():
            barrier.wait(timeout=3)
            return self.call("/psp/callbacks", raw=raw, headers=signature, cookie=False)[0]

        with ThreadPoolExecutor(max_workers=2) as executor:
            first, second = [executor.submit(callback) for _ in range(2)]
            self.assertEqual([first.result(), second.result()], [200, 200])
        self.assertEqual(self.call("/deposits", {"amountCents": 2500}, headers=headers),
                         (200, {"id": deposit["id"], "amount": "2500", "status": "COMPLETED"}))
        self.assertEqual(self.balances(), (2500, 2500))
        self.assertEqual(len(pending_events(self.wallet)), 2)

    def test_concurrent_bet_requests(self):
        self.deposit(1000)
        barrier = threading.Barrier(2)

        def request_bet():
            barrier.wait(timeout=3)
            return self.call("/rounds", {"roundId": uid(), "stakeCents": 800})[0]

        with ThreadPoolExecutor(max_workers=2) as executor:
            attempts = [executor.submit(request_bet) for _ in range(2)]
            self.assertEqual(sorted(attempt.result() for attempt in attempts), [201, 409])
        self.assertEqual(self.balances(), (200, 0))

    def test_duplicate_events_and_retry_after_failed_publishing(self):
        self.deposit(1000)
        bet = self.play(400)
        self.wallet.finish_round(bet["id"], "settle", 250)
        expected = pending_events(self.wallet)
        delivered = []

        def lost_ack(event):
            delivered.append(event)
            raise RuntimeError("Broker acknowledgment lost")

        with self.assertRaises(RuntimeError):
            publish_pending(self.wallet, lost_ack)
        self.assertEqual(pending_events(self.wallet), expected)
        self.assertEqual(publish_pending(self.wallet, delivered.append), 3)
        self.assertEqual(pending_events(self.wallet), [])
        self.assertEqual(delivered[0]["eventId"], delivered[1]["eventId"])
        for event in delivered + delivered[::-1]:
            project(self.wallet, event)
        self.assertEqual(self.wallet.overview(self.player)["ggr"], 150)
        with self.wallet.connection() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM applied_events").fetchone()[0], 2)

    def test_cancel_restores_original_buckets_and_reverses_prior_day_ggr(self):
        bet = self.mixed_stake()
        self.assertEqual(self.balances(), (0, 1800))
        self.now += timedelta(days=1)
        path = f"/demo/rounds/{bet['id']}/cancel"
        self.assertEqual(self.call(path, {})[0], 200)
        self.assertEqual(self.call(path, {})[0], 200)
        self.assertEqual(self.call(f"/demo/rounds/{bet['id']}/settle", {"winCents": 300})[0], 409)
        self.assertEqual(self.balances(), (100, 2000))
        self.assertEqual(self.wallet.overview(self.player)["bonus"]["wagered"], 1900)
        # Deliver reversals before stakes and each event twice to exercise order independence.
        events = pending_events(self.wallet)
        for event in list(reversed(events)) + events:
            project(self.wallet, event)
        self.assertEqual(self.wallet.overview(self.player)["ggr"], 0)
        with self.wallet.connection() as db:
            ggr = db.execute("SELECT day, cents FROM daily_ggr").fetchone()
        self.assertEqual(tuple(ggr), ("2026-12-20", 1900))

    def test_repeated_round_submission_uses_original_allocation(self):
        self.deposit(1000)
        data = {"roundId": uid(), "stakeCents": 800}
        self.assertEqual(self.call("/rounds", data)[0], 201)
        self.assertEqual(self.call("/rounds", data)[0], 200)
        self.assertEqual(self.call("/rounds", {**data, "stakeCents": 700})[0], 409)
        self.assertEqual(self.balances(), (200, 0))

    def test_bonus_completion_transfers_balance_and_awards_once(self):
        self.deposit(1000)
        self.deposit(2000)
        self.deposit(15_000)
        for _ in range(80):
            self.wallet.finish_round(self.play(500)["id"], "settle", 510)
        self.assertEqual(self.wallet.overview(self.player)["bonus"]["status"], "COMPLETED")
        self.assertEqual(self.balances(), (20_800, 0))
        self.assertEqual(self.play(501)["real_stake"], 501)

    def test_bonus_cap_and_expiry_with_late_cancel(self):
        self.deposit(12_000)
        self.assertEqual(self.wallet.overview(self.player)["bonus"]["required"], 200_000)
        for _ in range(24):
            self.play(500)
        late = self.play(500)
        self.now += timedelta(days=7)
        self.assertEqual(self.wallet.expire_due(), 1)
        self.assertEqual(self.wallet.expire_due(), 0)
        self.wallet.finish_round(late["id"], "cancel")
        self.assertEqual(self.balances(), (0, 0))
        self.assertEqual(self.wallet.overview(self.player)["bonus"]["status"], "EXPIRED")

    def test_transaction_pagination_and_ledger_immutability(self):
        self.deposit(2000)
        status, first = self.call("/transactions?limit=1")
        self.assertEqual(status, 200)
        self.assertEqual(first["items"][0]["type"], "BONUS_AWARD")
        _, second = self.call(f"/transactions?limit=1&before={first['nextCursor']}")
        self.assertEqual(second["items"][0]["type"], "DEPOSIT")
        self.assertIsNone(second["nextCursor"])
        with self.wallet.connection() as db:
            for sql in ("UPDATE ledger SET amount = 9999", "DELETE FROM ledger",
                        "INSERT OR REPLACE INTO ledger SELECT * FROM ledger WHERE id = 1"):
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute(sql)

    def test_session_isolation_cross_origin_and_integer_validation(self):
        self.assertEqual(self.call("/wallet", cookie=False)[0], 401)
        self.assertEqual(self.call("/session", {}, headers={"Origin": "https://example.test"})[0], 403)
        key = {"Idempotency-Key": uid()}
        for amount in (True, 1.0, "10", -1, 100_000_001):
            self.assertEqual(self.call("/deposits", {"amountCents": amount}, headers=key)[0], 400)
        other, _token = self.wallet.new_session()
        other_deposit, _ = self.wallet.create_deposit(other, uid(), 2000)
        self.assertEqual(self.call("/demo/psp", {"depositId": other_deposit["id"], "amountCents": 2000})[0], 404)

    def test_outbox_transaction_rolls_back_with_failed_wallet_mutation(self):
        self.deposit(1000)
        events = pending_events(self.wallet)
        with self.assertRaises(RuntimeError):
            with self.wallet.transaction() as db:
                self.wallet.record(db, self.player, "DEPOSIT", "real", 1, uid(), self.now.isoformat())
                raise RuntimeError("Simulated interruption before commit")
        self.assertEqual(pending_events(self.wallet), events)
        self.assertEqual(self.balances(), (1000, 0))


if __name__ == "__main__":
    unittest.main()
