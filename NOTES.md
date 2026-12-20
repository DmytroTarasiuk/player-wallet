# Implementation notes

## Stack and reasoning

- **Python and SQLite** keep the service small and make the database behavior easy to test. SQLite runs in WAL mode with full synchronous durability and foreign keys enabled. Each wallet mutation takes a write lock before reading any state used for the decision. On one host this gives deterministic serialization across API, relay, reporting, and expiry processes. It trades concurrent writers for simpler correctness.
- **Append-only ledger** stores signed cents and the resulting bucket balance. An insert trigger verifies that the new balance equals the previous balance plus the entry amount. Updates and deletes are rejected by triggers. Indexed reads of the latest entry per bucket provide current balances in the same consistent snapshot as bonus and reporting state. The application opens no routes for direct ledger mutation.
- **Apache Kafka in KRaft mode** supplies the requested event transport. A second trigger enqueues each ledger insert in the same transaction. The relay marks a record published only after delivery acknowledgement. The consumer atomically records event IDs and changes daily totals before committing Kafka offsets. Lost acknowledgements, process crashes, and repeated delivery therefore leave the projection correct. GGR is eventual and display order is independent of projection correctness.
- **Static HTML, CSS and JavaScript** use the same origin as the API. There is no frontend build chain. User-visible money formatting and input parsing use integer operations.
- **Payment and game auth** use separate credentials. PSP confirmation validates a constant-time HMAC digest comparison against the exact bytes before JSON parsing. Game settlement and cancellation require a provider bearer token. Sandbox routes are explicitly gated and verify player ownership inside the transaction. Browser sessions use hashed random tokens with expiration, HttpOnly and SameSite cookies, strict JSON requests, and same-origin mutation checks.
- **Resource limits** include a 4 KiB body limit, bounded connection handling with socket timeouts, bounded token buckets by source IP and player, operation-specific validation, and capped history queries. The limiter is process-local and uses the actual socket peer address. It will treat clients behind the same proxy or Docker forwarding peer as sharing that peer's budget.

## Business and technical assumptions

- The first *qualifying* completed deposit awards the welcome bonus. Earlier deposits below €20 do not consume eligibility. One award per player means the player identity represented by the sandbox cookie. No real PSP or external game engine is connected.
- Wagering credits the entire stake of a round opened and settled during the seven-day bonus period, including real-money stakes and losing rounds. Cancelled and unfinalized rounds do not count. The €5 cap applies at stake placement whenever the bonus is active. The expiry boundary is inclusive.
- The real win share is rounded to the nearest cent, with exact halves rounded up. The bonus bucket gets the remainder so credits always sum to the original payout.
- Cancellation restores the recorded split. If a round returns bonus funds after expiry, the ledger credits the original bucket and immediately forfeits the credit in the same transaction. After successful conversion, late bonus credits are immediately converted to real. This prevents open rounds from bypassing expiry or leaving an unusable bonus balance.
- GGR uses UTC. Stakes count on placement day, wins on settlement day, and cancellation reverses a stake on its original placement day even if it is cancelled later. A negative total is valid. The projection can show a transient contribution from a round before its cancellation is consumed. Conversion, awards, forfeitures, deposits, and every bonus-side entry are excluded.
- State transitions enforce semantic idempotency. Provider payment confirmations are identified by the deposit ID and immutable amount. Inbound requests support payouts up to €1,000,000 and balances up to 10^15 cents. A conflicting retry leaves the original transaction intact.
- The architecture assumes one host, local Docker volumes, a single relay and consumer group, and a trusted private Kafka network. The durable outbox protects committed data across temporary outages and process restarts with volumes intact. Losing or deleting a volume requires backup or replay recovery. Retained events and deduplication records grow with usage. Kafka's single broker and SQLite's single file are deliberate demo constraints.
- Both pending deposits and open rounds are listed up to 50 at a time in the SPA. The ledger uses cursor pagination independently.

## One additional working day

Add browser end-to-end coverage and failure injection at the broker-acknowledgement and offset-commit boundaries. Add reconciliation commands for ledger totals and GGR, outbox age and consumer lag metrics, correlation IDs, and a documented backup and recovery exercise. For a multi-host rollout, design the PostgreSQL migration, durable player authentication, separate database roles, and authenticated Kafka transport. Treat regulated payment controls and real provider onboarding as separate delivery work.

## AI assistance

OpenAI Codex analyzed the brief, proposed the transaction and event design, implemented the service and frontend, wrote the tests and documentation, and reviewed the race, replay, and expiry cases. Runtime verification and its environment limits are reported with the delivery.
