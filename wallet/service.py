"""Transactional wallet operations. All monetary values are integer EUR cents."""

import hashlib
import secrets
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from .observability import correlated, correlation_id

MAX_AMOUNT = 100_000_000
MAX_BALANCE = 10**15
MIN_DEPOSIT = 2_000
MAX_BONUS = 10_000
BONUS_STAKE_LIMIT = 500
WAGER_MULTIPLIER = 20
BONUS_VALIDITY = timedelta(days=7)
SESSION_DURATION = timedelta(days=30)


class WalletError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def utc_now():
    return datetime.now(timezone.utc)


def timestamp(value):
    return value.isoformat(timespec="microseconds")


def split_win(win, real_stake, bonus_stake):
    """Round the real share to the nearest cent, ties up, then assign the remainder."""
    total = real_stake + bonus_stake
    real = (2 * win * real_stake + total) // (2 * total)
    return real, win - real


class Wallet:
    def __init__(self, path, clock=utc_now):
        self.path = path
        self.clock = clock

    @contextmanager
    def connection(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("PRAGMA recursive_triggers = ON")
            db.execute("PRAGMA synchronous = FULL")
            yield db
        finally:
            db.close()

    def initialize(self):
        with self.connection() as db:
            db.execute("PRAGMA journal_mode = WAL")
            schema = Path(__file__).with_name("schema.sql").read_text()
            db.executescript("BEGIN IMMEDIATE;\n" + schema + "\nCOMMIT;")
        with self.transaction() as db:
            if "correlation_id" not in {row["name"] for row in db.execute("PRAGMA table_info(ledger)")}:
                db.execute("ALTER TABLE ledger ADD COLUMN correlation_id TEXT")


    @contextmanager
    def transaction(self, *, write=True):
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def new_session(self):
        token = secrets.token_urlsafe(32)
        player = str(uuid4())
        with self.transaction() as db:
            expiry = timestamp(self.clock() + SESSION_DURATION)
            db.execute("INSERT INTO players VALUES (?, ?, ?)", (player, self.token_hash(token), expiry))
        return player, token

    @staticmethod
    def token_hash(token):
        return hashlib.sha256(token.encode()).hexdigest()

    def authenticate(self, token):
        if not token or len(token) != 43:
            return None
        with self.connection() as db:
            row = db.execute(
                "SELECT id FROM players WHERE session_hash = ? AND session_expires_at > ?",
                (self.token_hash(token), timestamp(self.clock())),
            ).fetchone()
            return row["id"] if row else None

    @staticmethod
    def balance(db, player, bucket):
        row = db.execute(
            "SELECT balance_after FROM ledger WHERE player_id = ? AND bucket = ? ORDER BY id DESC LIMIT 1",
            (player, bucket),
        ).fetchone()
        return row["balance_after"] if row else 0

    def record(self, db, player, kind, bucket, amount, reference, now, report_day=None):
        if amount == 0:
            return
        balance_after = self.balance(db, player, bucket) + amount
        if not 0 <= balance_after <= MAX_BALANCE:
            raise WalletError(409, "Balance limit exceeded")
        db.execute(
            """INSERT INTO ledger(player_id,type,bucket,amount,balance_after,reference,timestamp,report_day,correlation_id)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (player, kind, bucket, amount, balance_after, reference, now, report_day, correlation_id.get()),
        )

    @staticmethod
    def bonus(db, player):
        return db.execute("SELECT * FROM bonuses WHERE player_id = ?", (player,)).fetchone()

    def transfer_bonus(self, db, player, amount, reference, now):
        self.record(db, player, "BONUS_CONVERT", "bonus", -amount, reference, now)
        self.record(db, player, "BONUS_CONVERT", "real", amount, reference, now)

    def expire(self, db, player, now):
        bonus = self.bonus(db, player)
        if bonus and bonus["status"] == "ACTIVE" and bonus["expires_at"] <= now:
            self.record(db, player, "BONUS_FORFEIT", "bonus", -self.balance(db, player, "bonus"),
                        bonus["deposit_id"], now)
            db.execute("UPDATE bonuses SET status = 'EXPIRED' WHERE player_id = ?", (player,))
            return self.bonus(db, player)
        return bonus

    def expire_due(self):
        with self.transaction() as db:
            now = timestamp(self.clock())
            players = db.execute(
                "SELECT player_id FROM bonuses WHERE status = 'ACTIVE' AND expires_at <= ? LIMIT 100",
                (now,),
            ).fetchall()
            for row in players:
                with correlated():
                    self.expire(db, row["player_id"], now)
        return len(players)

    def create_deposit(self, player, key, amount):
        with self.transaction() as db:
            row = db.execute(
                "SELECT * FROM deposits WHERE player_id = ? AND request_key = ?", (player, key)
            ).fetchone()
            if row:
                if row["amount"] != amount:
                    raise WalletError(409, "Idempotency key already used with a different amount")
                return dict(row), False
            deposit_id = str(uuid4())
            db.execute("INSERT INTO deposits VALUES (?, ?, ?, ?, 'PENDING')",
                       (deposit_id, player, key, amount))
            return {"id": deposit_id, "amount": amount, "status": "PENDING"}, True

    def confirm_deposit(self, deposit_id, amount=None, *, demo_player=None):
        with self.transaction() as db:
            row = db.execute("SELECT * FROM deposits WHERE id = ?", (deposit_id,)).fetchone()
            if not row or (demo_player is not None and row["player_id"] != demo_player):
                raise WalletError(404, "Deposit not found")
            if amount is not None and row["amount"] != amount:
                raise WalletError(409, "Confirmation amount does not match the deposit")
            if row["status"] == "COMPLETED":
                return {"id": deposit_id, "status": "COMPLETED"}
            player, amount = row["player_id"], row["amount"]
            instant = self.clock()
            now = timestamp(instant)
            bonus = self.expire(db, player, now)
            self.record(db, player, "DEPOSIT", "real", amount, deposit_id, now)
            db.execute("UPDATE deposits SET status = 'COMPLETED' WHERE id = ?", (deposit_id,))
            if bonus is None and amount >= MIN_DEPOSIT:
                award = min(amount, MAX_BONUS)
                expiry = timestamp(instant + BONUS_VALIDITY)
                db.execute(
                    "INSERT INTO bonuses VALUES (?, ?, ?, 0, ?, 'ACTIVE')", (player, deposit_id, award, expiry)
                )
                self.record(db, player, "BONUS_AWARD", "bonus", award, deposit_id, now)
            return {"id": deposit_id, "status": "COMPLETED"}

    def place_round(self, player, round_id, stake):
        with self.transaction() as db:
            existing = db.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone()
            if existing:
                if existing["player_id"] != player or existing["real_stake"] + existing["bonus_stake"] != stake:
                    raise WalletError(409, "Round ID already in use")
                return dict(existing), False
            now = timestamp(self.clock())
            bonus = self.expire(db, player, now)
            active = bool(bonus and bonus["status"] == "ACTIVE")
            if active and stake > BONUS_STAKE_LIMIT:
                raise WalletError(422, "Maximum stake while the welcome bonus is active is €5.00")
            real = min(stake, self.balance(db, player, "real"))
            bonus_stake = stake - real
            if bonus_stake > self.balance(db, player, "bonus"):
                raise WalletError(409, "Insufficient balance")
            db.execute("INSERT INTO rounds VALUES (?, ?, ?, ?, ?, ?, 'OPEN', NULL)",
                       (round_id, player, real, bonus_stake, now, active))
            self.record(db, player, "STAKE", "real", -real, round_id, now, now[:10])
            self.record(db, player, "STAKE", "bonus", -bonus_stake, round_id, now)
            return dict(db.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone()), True

    def finish_round(self, round_id, action, win=None, *, demo_player=None):
        target = {"settle": "SETTLED", "cancel": "CANCELLED"}[action]
        with self.transaction() as db:
            row = db.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone()
            if not row or (demo_player is not None and demo_player != row["player_id"]):
                raise WalletError(404, "Round not found")
            if row["status"] == target and row["win"] == win:
                return dict(row)
            if row["status"] != "OPEN":
                raise WalletError(409, "Round already finalized")

            player = row["player_id"]
            now = timestamp(self.clock())
            bonus = self.expire(db, player, now)
            if action == "cancel":
                real, bonus_credit = row["real_stake"], row["bonus_stake"]
                kind, report_day = "CANCEL", row["placed_at"][:10]
            else:
                real, bonus_credit = split_win(win, row["real_stake"], row["bonus_stake"])
                kind, report_day = "WIN", now[:10]
            self.record(db, player, kind, "real", real, round_id, now, report_day)
            self.record(db, player, kind, "bonus", bonus_credit, round_id, now)

            if bonus and bonus["status"] == "ACTIVE" and row["eligible"] and action == "settle":
                required = bonus["award"] * WAGER_MULTIPLIER
                wagered = min(required, bonus["wagered"] + row["real_stake"] + row["bonus_stake"])
                db.execute("UPDATE bonuses SET wagered = ? WHERE player_id = ?", (wagered, player))
                if wagered == required:
                    self.transfer_bonus(db, player, self.balance(db, player, "bonus"), round_id, now)
                    db.execute("UPDATE bonuses SET status = 'COMPLETED' WHERE player_id = ?", (player,))
            elif bonus_credit and bonus["status"] == "COMPLETED":
                self.transfer_bonus(db, player, bonus_credit, round_id, now)
            elif bonus_credit and bonus["status"] == "EXPIRED":
                self.record(db, player, "BONUS_FORFEIT", "bonus", -bonus_credit, round_id, now)

            db.execute("UPDATE rounds SET status = ?, win = ? WHERE id = ?", (target, win, round_id))
            return dict(db.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone())

    def overview(self, player):
        with self.transaction(write=False) as db:
            now = timestamp(self.clock())
            bonus = self.bonus(db, player)
            # If the sweep is due, take a write transaction and read again.
            if not (bonus and bonus["status"] == "ACTIVE" and bonus["expires_at"] <= now):
                return self.snapshot(db, player, bonus, now)
        with self.transaction() as db:
            now = timestamp(self.clock())
            return self.snapshot(db, player, self.expire(db, player, now), now)

    def snapshot(self, db, player, bonus, now):
        ggr = db.execute("SELECT cents FROM daily_ggr WHERE player_id = ? AND day = ?",
                         (player, now[:10])).fetchone()
        deposits = db.execute(
            "SELECT id, amount, status FROM deposits WHERE player_id = ? AND status = 'PENDING' "
            "ORDER BY rowid DESC LIMIT 50", (player,)
        ).fetchall()
        rounds = db.execute(
            "SELECT * FROM rounds WHERE player_id = ? AND status = 'OPEN' ORDER BY placed_at DESC, id LIMIT 50",
            (player,),
        ).fetchall()
        return {
            "real": self.balance(db, player, "real"), "bonusBalance": self.balance(db, player, "bonus"),
            "bonus": {**dict(bonus), "required": bonus["award"] * WAGER_MULTIPLIER} if bonus else None,
            "utcDay": now[:10], "ggr": ggr["cents"] if ggr else 0,
            "pendingDeposits": [dict(row) for row in deposits], "openRounds": [dict(row) for row in rounds],
        }

    def history(self, player, before, limit):
        with self.connection() as db:
            rows = db.execute(
                """SELECT id, type, bucket, amount, balance_after, reference, timestamp FROM ledger
                   WHERE player_id = ? AND id < ? ORDER BY id DESC LIMIT ?""",
                (player, before, limit + 1),
            ).fetchall()
        return {
            "items": [dict(row) for row in rows[:limit]],
            "nextCursor": str(rows[limit - 1]["id"]) if len(rows) > limit else None,
        }
