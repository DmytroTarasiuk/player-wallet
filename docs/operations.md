# Wallet operations

## Reconciliation

Run against the current database without stopping services.

```sh
docker compose exec -T api python -m wallet.admin reconcile ledger
docker compose exec -T api python -m wallet.admin reconcile ggr
docker compose exec -T api python -m wallet.admin reconcile all
```

Ledger reconciliation recomputes every running bucket balance from signed amounts in ledger order. It also checks outbox coverage and foreign keys. GGR reconciliation recomputes projected UTC daily totals from ledger rows referenced by the consumer's event receipts. It reports unapplied GGR events separately from a mismatched projection or a receipt with no corresponding GGR entry. Each check reads a consistent SQLite snapshot. Exit status 0 indicates a clean result, 1 indicates divergence, and 2 indicates outstanding GGR work. Record the output, check lag, and rerun after drain before escalating backlog. Preserve divergent files and logs for investigation.

## Metrics and correlation

Scrape `GET /metrics` on the Compose loopback binding. Keep it on a trusted network if running behind a proxy. Restrict its route at the proxy before exposing other application routes.

| Metric | Interpretation |
| --- | --- |
| `wallet_outbox_pending_events` | Committed wallet events awaiting a broker acknowledgement recorded in SQLite |
| `wallet_outbox_oldest_pending_age_seconds` | Age of the oldest queued ledger event, or zero when empty |
| `wallet_ggr_consumer_lag_messages` | Sum of latest broker high watermarks minus the consumer group's committed offsets, with missing offsets starting at the retained low watermark |
| `wallet_ggr_consumer_lag_sample_age_seconds` | Time since the last successful sample |
| `wallet_ggr_consumer_lag_sample_available` | 1 when a sample is at most 30 seconds old. Treat 0 as unavailable, including an unstarted or stalled reporting worker. |

The consumer samples roughly every 10 seconds. Lag covers Kafka messages that have already reached Kafka. Outbox metrics cover changes that have yet to be acknowledged. Alert on sustained age and lag, and on missing samples after a startup grace period. Metric names contain no player labels.

The API echoes a canonical UUID from `X-Correlation-ID`, or generates one. Search that ID in API mutation and error logs, in `ledger.correlation_id`, and in the Kafka event body. Old rows can have a null correlation ID. Background bonus expiry creates a correlation ID per player expiry. Correlation IDs identify processing attempts, while deposit keys, round IDs, and event IDs govern idempotency.

## Backup and recovery exercise

CI runs this exercise with `python3 tests/smoke_recovery.py` against its disposable stack. The automated drill restores into a fresh Compose project, replays Kafka, reconciles, and checks that a new target write leaves the source unchanged.

Use an isolated Compose project and synthetic wallet data for the manual drill. Run it from the repository root. The restored project binds a different host port. Use a protected local directory and remove drill data under your retention policy after the exercise.

1. Start a source stack and create a deposit, a settled round, and a cancelled round. Wait for reporting to converge. Record both balances, the day's GGR, and the reconciliation output. The example uses Compose's default project as the source.
2. Take an online SQLite backup and copy it out of the source container. SQLite's backup API includes committed WAL data. The command creates a new file with mode 0600 and checks integrity. Save the backup off-host with restricted access and record the time and commit tested.

   ```sh
   umask 077
   docker compose exec -T api python -m wallet.admin backup /data/drill.backup
   docker compose cp api:/data/drill.backup ./drill.backup
   docker compose exec -T api python -m wallet.admin reconcile all
   ```

3. Initialize the isolated target volume without starting any target API or worker. Restore into it, and requeue the retained events in the **restored copy**. This exercise assumes the source uses the default Compose topic and there are no other application data files in the newly created target volume.

   ```sh
   WALLET_PORT=8081 docker compose -p wallet-recovery-drill create api
   WALLET_PORT=8081 docker compose -p wallet-recovery-drill run --rm --no-deps -T api \
     python -c 'import pathlib, sqlite3, sys; p=pathlib.Path("/data/wallet.sqlite3"); data=sys.stdin.buffer.read(); f=p.open("xb"); f.write(data); f.close(); db=sqlite3.connect(p); db.execute("UPDATE outbox SET published_at=NULL"); db.execute("DELETE FROM reporting_metrics"); db.commit(); db.close()' \
     < drill.backup
   WALLET_PORT=8081 docker compose -p wallet-recovery-drill up -d --wait --wait-timeout 180
   ```

4. Wait for the restored project's pending outbox and consumer lag to reach zero. Run reconciliation there and compare against the captured baseline. Existing event receipts prevent replay from double-counting previously projected events. Submit one fresh round to the restored API, with an isolated browser session or a synthetic API cookie jar, and confirm the ledger, outbox, and reporting advance. Record recovery time and observed snapshot age.

   ```sh
   curl -fsS http://127.0.0.1:8081/metrics
   WALLET_PORT=8081 docker compose -p wallet-recovery-drill exec -T api python -m wallet.admin reconcile all
   ```

An older SQLite snapshot omits wallet transactions made after it. Use the snapshot timestamp and provider reconciliation to establish the recovery point. When restoring SQLite, use a fresh Kafka topic and consumer group and replay retained outbox rows. Pairing an older projection with newer committed offsets could skip required events. Keep recovered and original stacks isolated until promotion. A partial backup transfer must be discarded and retried before opening the target wallet.
