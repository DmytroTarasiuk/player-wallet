"""Read-only reconciliation and consistent SQLite snapshots."""

import argparse
import json
import os
import sqlite3
from pathlib import Path

from .service import Wallet


def reconcile_ledger(wallet):
    with wallet.transaction(write=False) as db:
        mismatches = db.execute(
            """WITH running AS (
                 SELECT id, balance_after, SUM(amount) OVER (
                   PARTITION BY player_id, bucket ORDER BY id ROWS UNBOUNDED PRECEDING
                 ) AS expected FROM ledger
               ) SELECT COUNT(*) FROM running WHERE expected <> balance_after"""
        ).fetchone()[0]
        missing = db.execute(
            """SELECT COUNT(*) FROM ledger l LEFT JOIN outbox o ON o.event_id=l.id
               WHERE o.event_id IS NULL"""
        ).fetchone()[0]
        foreign_key_violations = len(db.execute("PRAGMA foreign_key_check").fetchall())
        checked = db.execute("SELECT COUNT(*) FROM ledger").fetchone()[0]
    return {"ledgerEntries": checked, "balanceMismatches": mismatches,
            "missingOutboxEntries": missing, "foreignKeyViolations": foreign_key_violations}


def reconcile_ggr(wallet):
    with wallet.transaction(write=False) as db:
        row = db.execute(
            """WITH expected AS (
                 SELECT player_id, report_day day, SUM(-l.amount) cents
                 FROM ledger l JOIN outbox o ON o.event_id=l.id
                 JOIN applied_events a ON a.event_id=o.delivery_id
                 WHERE report_day IS NOT NULL GROUP BY player_id, report_day
               ), report_keys AS (
                 SELECT player_id, day FROM expected UNION SELECT player_id, day FROM daily_ggr
               ), mismatches AS (
                 SELECT 1 FROM report_keys k LEFT JOIN expected e USING(player_id, day)
                 LEFT JOIN daily_ggr d USING(player_id, day)
                 WHERE e.cents IS NULL OR d.cents IS NULL OR e.cents <> d.cents
               ), eligible AS (
                 SELECT o.delivery_id FROM ledger l JOIN outbox o ON o.event_id=l.id
                 WHERE l.report_day IS NOT NULL
               )
               SELECT (SELECT COUNT(*) FROM mismatches),
                      (SELECT COUNT(*) FROM eligible e LEFT JOIN applied_events a
                       ON a.event_id=e.delivery_id WHERE a.event_id IS NULL),
                      (SELECT COUNT(*) FROM applied_events a LEFT JOIN eligible e
                       ON e.delivery_id=a.event_id WHERE e.delivery_id IS NULL)"""
        ).fetchone()
    return {"ggrMismatches": row[0], "unappliedEvents": row[1], "unexpectedAppliedEvents": row[2]}


def backup(wallet, destination):
    destination = Path(destination)
    descriptor = os.open(destination, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(descriptor)
    try:
        with wallet.connection() as source:
            target = sqlite3.connect(destination)
            try:
                source.backup(target)
                if target.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise RuntimeError("Backup integrity check failed")
                target.execute("PRAGMA journal_mode=DELETE")
            finally:
                target.close()
    except BaseException:
        destination.unlink()
        raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=os.getenv("WALLET_DB", "wallet.sqlite3"))
    commands = parser.add_subparsers(dest="command", required=True)
    reconcile = commands.add_parser("reconcile")
    reconcile.add_argument("target", choices=("ledger", "ggr", "all"))
    snapshot = commands.add_parser("backup")
    snapshot.add_argument("destination")
    options = parser.parse_args()
    if not Path(options.db).is_file():
        parser.error("Database file does not exist")
    wallet = Wallet(options.db)
    if options.command == "backup":
        backup(wallet, options.destination)
        return
    result = {}
    if options.target in ("ledger", "all"):
        result.update(reconcile_ledger(wallet))
    if options.target in ("ggr", "all"):
        result.update(reconcile_ggr(wallet))
    print(json.dumps(result, sort_keys=True))
    if any(value for name, value in result.items() if name not in ("ledgerEntries", "unappliedEvents")):
        raise SystemExit(1)
    if result.get("unappliedEvents"):
        raise SystemExit(2)


if __name__ == "__main__":
    main()
