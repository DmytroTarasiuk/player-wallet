# Player Wallet

Single-page EUR wallet demo with a real balance, a welcome bonus, signed payment callbacks, game rounds, transaction history, and daily GGR projected from Kafka.

## Run locally

Requires Docker Engine or Docker Desktop with Docker Compose v2.

```sh
docker compose up
```

Open [the wallet](http://127.0.0.1:8080). The app creates an isolated player session in your browser.

1. Create a €20.00 deposit and select **Simulate Provider**. Both balances become €20.00.
2. Open a €5.00 round and settle with a €2.50 payout. The real balance becomes €17.50, the bonus balance stays €20.00, and €5.00 counts towards wagering. Today's GGR reaches €2.50 once reporting catches up.
3. Open and cancel another round. The original funds return to their source buckets. The cancellation reverses the round's contribution to GGR.
4. Use **Older** and **Newer** to page through ledger history.

Compose binds the wallet to loopback. Set `WALLET_PORT` to change the host port. Use `docker compose down` to stop without dropping the named volumes. The demo provider endpoints are enabled by default in Compose. `DEMO_MODE=0` disables them and requires separate `PSP_SECRET` and `GAME_TOKEN` values of at least 32 bytes. Demo mode generates ephemeral secrets when none are configured. Set `SECURE_COOKIE=1` when serving behind an HTTPS proxy that preserves the public Host header.

## Automated tests

With Python 3.11 or newer and SQLite 3.37 or newer:

```sh
python3 -m unittest discover -s tests -v
WALLET_TEST_TCP=1 python3 -m unittest discover -s tests -v
```

The first command exercises the HTTP parser and handlers in process with real SQLite transactions. The second runs the same API tests over a loopback socket. Both cover cent allocation and rounding, concurrent submissions, repeated provider callbacks, GGR deduplication, cancellations, bonus completion and expiry, session isolation, rollback, and ledger immutability.

Run the service and broker smoke test with Docker:

```sh
docker compose up -d --build --wait --wait-timeout 180
python3 tests/smoke_compose.py --kafka-outage
```

The outage smoke test is for a disposable demo stack. It stops Kafka, commits wallet changes, restarts the API and relay, brings Kafka back, and checks eventual GGR and cancellation. Omit `--kafka-outage` for a smoke run that leaves services running.

For the browser smoke test on a running demo, install Playwright and its Chromium build, then run the test.

```sh
python3 -m pip install playwright==1.56.0
python3 -m playwright install chromium
python3 tests/smoke_browser.py
```

## API

Send amounts as JSON integer cents. Responses encode cents as decimal strings so clients can parse them without binary floating point. IDs and idempotency keys are canonical UUID strings. POST requests use `Content-Type: application/json`.

| Method and path | Request and result |
| --- | --- |
| `POST /session` | `{}`. Creates or reuses the cookie-authenticated sandbox player. |
| `GET /wallet` | Player balances, bonus, pending deposits, open rounds, and today's UTC GGR. |
| `GET /transactions?limit=8&before=…` | Ledger history in descending order. Omit `before` on the first page. Pass the returned `nextCursor` for the next page. |
| `POST /deposits` | Player session and `Idempotency-Key` header. Body `{"amountCents":2000}`. Responds with a deposit ID and `PENDING` status. |
| `POST /psp/callbacks` | `{"depositId":"…","amountCents":2000,"currency":"EUR","status":"COMPLETED"}` and `X-Signature` containing the 64-character hex HMAC-SHA256 of the exact request bytes. A bad signature returns 401. |
| `POST /rounds` | Player session and `{"roundId":"…","stakeCents":500}`. Opens the round and debits the stake. |
| `POST /rounds/{roundId}/settle` | Game provider bearer token and `{"winCents":250}`. A zero win settles a loss. |
| `POST /rounds/{roundId}/cancel` | Game provider bearer token and `{}`. Returns the original stake on an open round. |

Reusing an idempotency key or round ID with the same operation returns the recorded resource. A conflicting request returns 409. The UI's provider controls use session-scoped `/demo` routes and keep provider credentials on the server.

## Services

The API serves static frontend assets and writes SQLite. A relay publishes every committed ledger row to `wallet.events.v1`. The reporting consumer applies real-money stake, win, and cancellation events to per-player daily GGR. A separate worker expires bonuses. The SQLite volume holds wallet state, event publication status, and reporting state. The Kafka volume holds the topic and consumer offsets.

See [NOTES.md](NOTES.md) for design decisions, assumptions, and the next-day plan.

## Operations and rollout

Run `python3 tests/smoke_boundaries.py` against a disposable Compose stack to kill the relay immediately after a real Kafka acknowledgement and kill reporting after the database commit but before the Kafka offset commit. The test verifies a duplicate record appears on the broker and replay changes GGR once. GitHub Actions also runs the Playwright flow, including a lost deposit response, refresh recovery, mobile viewport, and player isolation.

See the [operations runbook](docs/operations.md) for reconciliation, metrics, request tracing, and a backup/recovery drill. The [multi-host rollout design](docs/multi-host.md) covers PostgreSQL, durable authentication, least-privilege roles, and authenticated Kafka.
