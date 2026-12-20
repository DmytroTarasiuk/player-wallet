"""Correlation context and low-cardinality metrics for the single-host deployment."""

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from uuid import uuid4

correlation_id = ContextVar("correlation_id", default=None)


@contextmanager
def correlated(value=None):
    token = correlation_id.set(value or str(uuid4()))
    try:
        yield correlation_id.get()
    finally:
        correlation_id.reset(token)


def age(now, value):
    return int(max(0, (now - datetime.fromisoformat(value)).total_seconds())) if value else 0


def render_metrics(wallet):
    with wallet.transaction(write=False) as db:
        backlog = db.execute(
            """SELECT COUNT(*), MIN(l.timestamp)
               FROM outbox o JOIN ledger l ON l.id = o.event_id WHERE o.published_at IS NULL"""
        ).fetchone()
        sample = db.execute("SELECT lag, sampled_at FROM reporting_metrics WHERE id = 1").fetchone()
    now = wallet.clock()
    sample_age = age(now, sample["sampled_at"]) if sample else 0
    values = {
        "wallet_outbox_pending_events": backlog[0],
        "wallet_outbox_oldest_pending_age_seconds": age(now, backlog[1]),
        "wallet_ggr_consumer_lag_sample_available": int(sample is not None and sample_age <= 30),
    }
    if sample:
        values.update(wallet_ggr_consumer_lag_messages=sample["lag"],
                      wallet_ggr_consumer_lag_sample_age_seconds=sample_age)
    return "".join(f"# TYPE {name} gauge\n{name} {value}\n" for name, value in values.items())
