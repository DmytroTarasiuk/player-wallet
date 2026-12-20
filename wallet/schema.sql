CREATE TABLE IF NOT EXISTS players (
  id TEXT PRIMARY KEY,
  session_hash TEXT NOT NULL UNIQUE,
  session_expires_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS deposits (
  id TEXT PRIMARY KEY,
  player_id TEXT NOT NULL REFERENCES players(id),
  request_key TEXT NOT NULL,
  amount INTEGER NOT NULL CHECK (amount > 0),
  status TEXT NOT NULL CHECK (status IN ('PENDING','COMPLETED')),
  UNIQUE (player_id, request_key)
) STRICT;

CREATE TABLE IF NOT EXISTS bonuses (
  player_id TEXT PRIMARY KEY REFERENCES players(id),
  deposit_id TEXT NOT NULL UNIQUE REFERENCES deposits(id),
  award INTEGER NOT NULL CHECK (award BETWEEN 2000 AND 10000),
  wagered INTEGER NOT NULL DEFAULT 0 CHECK (wagered BETWEEN 0 AND 200000),
  expires_at TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE','COMPLETED','EXPIRED'))
) STRICT;
CREATE INDEX IF NOT EXISTS bonus_expiry ON bonuses(status, expires_at);

CREATE TABLE IF NOT EXISTS rounds (
  id TEXT PRIMARY KEY,
  player_id TEXT NOT NULL REFERENCES players(id),
  real_stake INTEGER NOT NULL CHECK (real_stake >= 0),
  bonus_stake INTEGER NOT NULL CHECK (bonus_stake >= 0),
  placed_at TEXT NOT NULL,
  eligible INTEGER NOT NULL CHECK (eligible IN (0,1)),
  status TEXT NOT NULL CHECK (status IN ('OPEN','SETTLED','CANCELLED')),
  win INTEGER CHECK (win >= 0),
  CHECK (real_stake + bonus_stake > 0),
  CHECK ((status = 'SETTLED') = (win IS NOT NULL))
) STRICT;
CREATE INDEX IF NOT EXISTS player_rounds ON rounds(player_id, status, placed_at DESC, id);

CREATE TABLE IF NOT EXISTS ledger (
  id INTEGER PRIMARY KEY AUTOINCREMENT CHECK (id > 0),
  player_id TEXT NOT NULL REFERENCES players(id),
  type TEXT NOT NULL CHECK (type IN (
    'DEPOSIT','BONUS_AWARD','STAKE','WIN','CANCEL','BONUS_CONVERT','BONUS_FORFEIT'
  )),
  bucket TEXT NOT NULL CHECK (bucket IN ('real','bonus')),
  amount INTEGER NOT NULL CHECK (amount <> 0),
  balance_after INTEGER NOT NULL CHECK (balance_after >= 0),
  reference TEXT NOT NULL,
  timestamp TEXT NOT NULL,
  report_day TEXT,
  CHECK ((report_day IS NOT NULL) = (bucket = 'real' AND type IN ('STAKE','WIN','CANCEL')))
) STRICT;
CREATE INDEX IF NOT EXISTS wallet_balance ON ledger(player_id, bucket, id DESC);
CREATE INDEX IF NOT EXISTS wallet_history ON ledger(player_id, id DESC);

CREATE TABLE IF NOT EXISTS outbox (
  event_id INTEGER PRIMARY KEY REFERENCES ledger(id),
  delivery_id TEXT NOT NULL UNIQUE DEFAULT (lower(hex(randomblob(16)))),
  published_at TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(event_id) WHERE published_at IS NULL;

CREATE TRIGGER IF NOT EXISTS ledger_validate_balance BEFORE INSERT ON ledger
WHEN NEW.id <> -1 OR NEW.balance_after <> NEW.amount + COALESCE((
  SELECT balance_after FROM ledger WHERE player_id = NEW.player_id AND bucket = NEW.bucket
  ORDER BY id DESC LIMIT 1
), 0)
BEGIN
  SELECT RAISE(ABORT, 'ledger balance mismatch');
END;

CREATE TRIGGER IF NOT EXISTS ledger_append_event AFTER INSERT ON ledger
BEGIN
  INSERT INTO outbox(event_id) VALUES (NEW.id);
END;

CREATE TRIGGER IF NOT EXISTS ledger_immutable_update BEFORE UPDATE ON ledger
BEGIN
  SELECT RAISE(ABORT, 'ledger is append-only');
END;
CREATE TRIGGER IF NOT EXISTS ledger_immutable_delete BEFORE DELETE ON ledger
BEGIN
  SELECT RAISE(ABORT, 'ledger is append-only');
END;

CREATE TABLE IF NOT EXISTS applied_events (
  event_id TEXT PRIMARY KEY
) STRICT;
CREATE TABLE IF NOT EXISTS daily_ggr (
  player_id TEXT NOT NULL REFERENCES players(id),
  day TEXT NOT NULL,
  cents INTEGER NOT NULL,
  PRIMARY KEY (player_id, day)
) STRICT;

CREATE TABLE IF NOT EXISTS reporting_metrics (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  lag INTEGER NOT NULL CHECK (lag >= 0),
  sampled_at TEXT NOT NULL
) STRICT;
