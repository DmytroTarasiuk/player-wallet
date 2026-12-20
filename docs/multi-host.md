# Multi-host rollout design

The current Compose stack targets one host. This document describes the migration and its acceptance gates.

## PostgreSQL and transaction boundaries

Use PostgreSQL on a highly available service with tested point-in-time recovery. Store monetary values as `BIGINT` cents, time as `timestamptz`, and report days as UTC dates. Keep immutable UUID event IDs and import original ledger sequence, player, account, deposit, round, and reference IDs. Import bonus deadlines and GGR receipts alongside the ledger and outbox. Verify all amounts fit existing limits before copying.

Use a per-player wallet row as the serialization point. At transaction start, lock it with `SELECT … FOR UPDATE` before reading balances or changing deposits, rounds, bonuses, or the ledger. For provider operations, resolve the immutable owner first and re-read mutable resources after acquiring the lock. Retain uniqueness for round IDs, per-player idempotency keys, one bonus per player, and deterministic provider payment identifiers. Keep a single lock order across all writers. Verify debit and conversion balances inside the transaction, append events in the same commit, and keep the reporting receipt and rollup update atomic. Add bounded retries for deadlocks and serialization failures using unchanged idempotency keys.

Relay workers lease available outbox work with `FOR UPDATE SKIP LOCKED` and a short transaction. Publish outside the transaction and record acknowledgement only if the lease token still matches. Expired leases return to the queue. An acknowledgement lost after broker delivery may produce a duplicate with the original event ID. Preserve per-player publication order by leasing only the oldest unpublished event per player. Expiry workers claim due players using the same lock order and recheck status and expiry after locking.

For cutover, first rehearse the import from a SQLite snapshot in staging. Reconcile every ledger bucket, GGR day and receipt, then record outbox and high-water marks. Freeze SQLite writers and workers, capture a final consistent backup, import it, verify row counts and running totals, and set the next ledger sequence above the imported maximum. Start against a new Kafka topic and group and replay retained outbox events with original IDs. Gate traffic on reconciliation, lag, provider replay, expiry, concurrent debit and multi-worker tests. A switch back to SQLite is straightforward before accepting PostgreSQL writes. After that point, freeze traffic again and reconcile or forward-recover PostgreSQL commits before any rollback.

## Durable player authentication

Persist a stable player ID independently of sessions. Map authenticated identities by unique issuer and subject from an OIDC provider. Use the authorization code flow with PKCE and validate issuer, audience, state, nonce, and expiry. Use an opaque random session token in a Secure HttpOnly SameSite cookie. Store only its digest alongside player ID, expiry, and revocation metadata. Support multiple sessions per player, logout, rotation on authentication, account disablement, and credential recovery through the identity provider. Inventory authorization tests for session isolation, revocation, provider service identity, and CSRF. Treat linking existing sandbox balances to authenticated players as an explicit migration policy that requires proof of account ownership.

## Separate database and Kafka identities

| Database role | Grants |
| --- | --- |
| Schema owner and migrator | Owns and migrates tables, indexes, and functions. Uses a deployment identity with no routine runtime access. |
| Wallet API | Reads wallet and projection views and executes narrowly scoped mutation routines. No update, delete, truncate or DDL rights on ledger rows. |
| Expiry worker | Executes the expiry routine against eligible wallets. |
| Outbox relay | Reads unpublished payloads and updates lease and acknowledgement metadata. No balance mutation rights. |
| Reporting worker | Inserts event receipts and updates GGR rows and its operational metrics. Account and wallet data is read-only where needed. |
| Reconciliation and backup | Dedicated audited access to consistency views and backup operations as required. |

Use TLS with hostname verification between clients and Kafka. Use dedicated service principals with SASL/SCRAM or mTLS and keep credentials in a secret manager with rotation overlap. Grant relay Write on the wallet topic and the cluster IdempotentWrite permission if required by the Kafka ACL model. Grant reporting Read on the wallet topic and its own consumer group. Reserve topic creation and ACL management for an operations identity. Restrict broker network ingress, run a replicated topic with `acks=all` and an appropriate minimum ISR, and verify that revocation and credential rotation work during relay and reporting traffic. Define replay retention and cross-host lag monitoring before cutover.

## Separate delivery work

Regulated payment controls, real PSP and game provider onboarding, contracts, chargebacks, withdrawals, and jurisdiction-specific operation are separate work streams. This design retains the sandbox provider and avoids baking a particular vendor's controls into the migration.
