"""Same-origin demo UI and JSON API."""

import hmac
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
from http import HTTPStatus
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

from .observability import correlated, correlation_id, render_metrics
from .service import MAX_AMOUNT, SESSION_DURATION, Wallet, WalletError

WEB = Path(__file__).resolve().parents[1] / "web"
ASSETS = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
          "/styles.css": ("styles.css", "text/css")}
MAX_BODY = 4096
MAX_CURSOR = 9_223_372_036_854_775_807
COOKIE = "wallet_session"
CENT_FIELDS = frozenset({
    "amount", "balance_after", "real", "bonusBalance", "ggr", "award",
    "wagered", "required", "real_stake", "bonus_stake", "win",
})
SIGNATURE = re.compile(r"[0-9a-fA-F]{64}", re.ASCII)


class RateLimiter:
    """Bounded, process-local token buckets keyed by peer IP or player."""

    def __init__(self):
        self.lock = threading.Lock()
        self.entries = {}
        self.next_cleanup = 0

    def allow(self, scope, identity, per_minute, burst):
        now = time.monotonic()
        key = (scope, identity)
        with self.lock:
            if now >= self.next_cleanup:
                self.entries = {key: value for key, value in self.entries.items() if now - value[1] < 120}
                self.next_cleanup = now + 30
            if key not in self.entries and len(self.entries) >= 20_000:
                return False
            remaining, last = self.entries.get(key, (burst, now))
            available = min(burst, remaining + (now - last) * per_minute / 60)
            allowed = available >= 1
            self.entries[key] = (available - int(allowed), now)
            return allowed


def require_shape(data, *fields):
    if set(data) != set(fields):
        raise WalletError(400, "Unexpected or missing fields")


def cents(value, minimum=1):
    if type(value) is not int or not minimum <= value <= MAX_AMOUNT:
        raise WalletError(400, f"Amount must be an integer from {minimum} to {MAX_AMOUNT} cents")
    return value


def identifier(value):
    try:
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError
        return value
    except ValueError as exc:
        raise WalletError(400, "Expected a canonical UUID") from exc


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON key")
    return result


def reject_constant(_value):
    raise ValueError("Invalid JSON constant")


def signed_digest(secret, raw):
    return hmac.digest(secret, raw, "sha256")


def verify_signature(secret, raw, signature):
    if not SIGNATURE.fullmatch(signature) or not hmac.compare_digest(
        bytes.fromhex(signature), signed_digest(secret, raw)
    ):
        raise WalletError(401, "Invalid payment signature")


def response_data(value):
    """Emit cents as decimal strings so JSON clients can retain integer precision."""
    if isinstance(value, dict):
        return {
            key: str(item) if key in CENT_FIELDS and type(item) is int else response_data(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [response_data(item) for item in value]
    return value


class WalletHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64

    def __init__(self, address, wallet, *, psp_secret, game_token, demo=False, secure_cookie=False):
        self.wallet = wallet
        self.psp_secret = psp_secret
        self.game_token = game_token
        self.demo = demo
        self.secure_cookie = secure_cookie
        self.limiter = RateLimiter()
        self.slots = threading.BoundedSemaphore(32)
        super().__init__(address, WalletHandler)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


class WalletHandler(BaseHTTPRequestHandler):
    server_version = "Wallet"
    sys_version = ""

    def setup(self):
        self.request.settimeout(8)
        super().setup()

    def log_message(self, _format, *_args):
        # Exclude raw request targets and headers from logs.
        pass

    def send_content(self, status, content, content_type, headers=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("X-Correlation-ID", correlation_id.get())
        self.response_status = status
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; "
                         "frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(content)

    def json_response(self, status, data, headers=None):
        content = json.dumps(response_data(data), separators=(",", ":"), allow_nan=False).encode()
        self.send_content(status, content, "application/json", headers)

    def limit(self, scope, identity, per_minute, burst):
        if not self.server.limiter.allow(scope, identity, per_minute, burst):
            raise WalletError(429, "Too many requests. Retry in a few seconds.")

    def do_GET(self):
        self.handle_api("GET")

    def do_POST(self):
        self.handle_api("POST")

    def handle_api(self, method):
        values = self.headers.get_all("X-Correlation-ID", [])
        supplied = None
        if len(values) == 1 and len(values[0]) == 36:
            try:
                supplied = identifier(values[0])
            except WalletError:
                pass
        self.response_status = 0
        with correlated(supplied):
            try:
                self.dispatch(method)
            finally:
                if method == "POST" or self.response_status >= 500:
                    logging.info("request method=%s status=%s correlation_id=%s",
                                 method, self.response_status, correlation_id.get())

    def dispatch(self, method):
        try:
            try:
                target = urlsplit(self.path)
            except ValueError as exc:
                raise WalletError(400, "Invalid request target") from exc
            if target.netloc or target.scheme or not target.path.startswith("/"):
                raise WalletError(400, "Invalid request target")
            self.route(method, target.path, target.query)
        except WalletError as exc:
            self.json_response(exc.status, {"error": str(exc)}, {"Retry-After": "5"} if exc.status == 429 else None)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            return
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                self.json_response(503, {"error": "Wallet is busy. Retry with the same request ID."},
                                   {"Retry-After": "1"})
            else:
                logging.exception("Database operation failed correlation_id=%s", correlation_id.get())
                self.json_response(500, {"error": HTTPStatus.INTERNAL_SERVER_ERROR.phrase})
        except Exception:
            logging.exception("Request failed correlation_id=%s", correlation_id.get())
            self.json_response(500, {"error": HTTPStatus.INTERNAL_SERVER_ERROR.phrase})

    def raw_body(self):
        lengths = self.headers.get_all("Content-Length", [])
        if self.headers.get_all("Transfer-Encoding") or len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,10}", lengths[0]):
            raise WalletError(400, "A single valid Content-Length is required")
        length = int(lengths[0])
        if length > MAX_BODY:
            raise WalletError(413, "Request body is too large")
        raw = self.rfile.read(length)
        if len(raw) != length:
            raise WalletError(400, "Incomplete request body")
        return raw

    def json_body(self, raw):
        if self.headers.get_content_type() != "application/json":
            raise WalletError(415, "Content-Type must be application/json")
        try:
            data = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object, parse_constant=reject_constant)
        except (ValueError, RecursionError) as exc:
            raise WalletError(400, "Invalid JSON body") from exc
        if not isinstance(data, dict):
            raise WalletError(400, "Expected a JSON object")
        return data

    def player(self):
        try:
            cookies = SimpleCookie(self.headers.get("Cookie", ""))
        except CookieError:
            return None
        session = cookies.get(COOKIE)
        return self.server.wallet.authenticate(session.value if session else None)

    def check_browser_origin(self):
        scheme = "https" if self.server.secure_cookie else "http"
        expected = f"{scheme}://{self.headers.get('Host', '')}"
        origin = self.headers.get("Origin")
        if (self.headers.get("Sec-Fetch-Site") in ("cross-site", "same-site")
                or (origin is not None and origin != expected)):
            raise WalletError(403, "Cross-origin mutation rejected")

    def payment(self, raw, signature, *, player=None):
        verify_signature(self.server.psp_secret, raw, signature)
        data = self.json_body(raw)
        require_shape(data, "depositId", "amountCents", "currency", "status")
        if data["currency"] != "EUR" or data["status"] != "COMPLETED":
            raise WalletError(400, "Expected a completed EUR payment")
        return self.server.wallet.confirm_deposit(
            identifier(data["depositId"]), cents(data["amountCents"]), demo_player=player,
        )

    def route(self, method, path, query):
        peer = self.client_address[0]
        self.limit("ip", peer, 300, 100)
        wallet = self.server.wallet
        if method == "GET" and path in ASSETS:
            filename, mime = ASSETS[path]
            self.send_content(200, (WEB / filename).read_bytes(), f"{mime}; charset=utf-8")
            return
        if method == "GET" and path == "/metrics":
            metrics = render_metrics(wallet)
            self.send_content(200, metrics.encode(), "text/plain; version=0.0.4; charset=utf-8")
            return
        if method == "GET" and path == "/healthz":
            with wallet.connection() as db:
                db.execute("SELECT id FROM players LIMIT 1").fetchone()
            self.json_response(200, {"status": "ok"})
            return
        if method == "POST" and path == "/psp/callbacks":
            self.limit("psp", peer, 120, 40)
            signatures = self.headers.get_all("X-Signature", [])
            result = self.payment(self.raw_body(), signatures[0] if len(signatures) == 1 else "")
            self.json_response(200, result)
            return

        action = re.fullmatch(r"/(demo/)?rounds/([^/]+)/(settle|cancel)", path)
        if method == "POST" and action and not action[1]:
            provided = self.headers.get("Authorization", "").encode()
            if not hmac.compare_digest(provided, b"Bearer " + self.server.game_token):
                raise WalletError(401, "Game provider authentication required")
            self.limit("game", peer, 120, 40)
            self.handle_round_result(action, self.json_body(self.raw_body()))
            return

        if method == "POST":
            self.check_browser_origin()
        player = self.player()
        if method == "POST" and path == "/session":
            require_shape(self.json_body(self.raw_body()))
            if player:
                self.json_response(200, {"playerId": player, "demo": self.server.demo})
                return
            self.limit("session", peer, 10, 5)
            player, token = wallet.new_session()
            cookie = (f"{COOKIE}={token}; Path=/; Max-Age={int(SESSION_DURATION.total_seconds())}; "
                      "HttpOnly; SameSite=Strict")
            if self.server.secure_cookie:
                cookie += "; Secure"
            self.json_response(201, {"playerId": player, "demo": self.server.demo}, {"Set-Cookie": cookie})
            return
        if not player:
            raise WalletError(401, "Player session required")

        if method == "GET" and path == "/wallet":
            self.json_response(200, wallet.overview(player))
            return
        if method == "GET" and path == "/transactions":
            try:
                params = parse_qs(query, strict_parsing=True, max_num_fields=2)
                if any(key not in ("before", "limit") or len(values) != 1 for key, values in params.items()):
                    raise ValueError
                before = int(params.get("before", [MAX_CURSOR])[0])
                limit = int(params.get("limit", [10])[0])
                if not 1 <= limit <= 100 or not 1 <= before <= MAX_CURSOR:
                    raise ValueError
            except ValueError as exc:
                raise WalletError(400, "Invalid pagination parameters") from exc
            self.json_response(200, wallet.history(player, before, limit))
            return
        if method != "POST" or (path.startswith("/demo/") and not self.server.demo):
            raise WalletError(404, "Route not found")
        self.limit("player-write", player, 90, 30)
        data = self.json_body(self.raw_body())

        if path == "/deposits":
            require_shape(data, "amountCents")
            result, created = wallet.create_deposit(
                player, identifier(self.headers.get("Idempotency-Key")), cents(data["amountCents"]),
            )
            self.json_response(201 if created else 200, {key: result[key] for key in ("id", "amount", "status")})
        elif path == "/rounds":
            require_shape(data, "roundId", "stakeCents")
            result, created = wallet.place_round(player, identifier(data["roundId"]), cents(data["stakeCents"]))
            self.json_response(201 if created else 200, result)
        elif path == "/demo/psp":
            require_shape(data, "depositId", "amountCents")
            raw = json.dumps({**data, "currency": "EUR", "status": "COMPLETED"}).encode()
            self.json_response(200, self.payment(raw, signed_digest(self.server.psp_secret, raw).hex(), player=player))
        elif action and action[1]:
            self.handle_round_result(action, data, player)
        else:
            raise WalletError(404, "Route not found")

    def handle_round_result(self, action, data, player=None):
        win = None
        if action[3] == "settle":
            require_shape(data, "winCents")
            win = cents(data["winCents"], 0)
        else:
            require_shape(data)
        result = self.server.wallet.finish_round(identifier(action[2]), action[3], win, demo_player=player)
        self.json_response(200, result)


def configured_secret(key, demo):
    value = os.getenv(key, "").encode()
    if demo and not value:
        return secrets.token_hex(32).encode()
    if len(value) < 32:
        raise SystemExit(f"{key} must contain at least 32 bytes")
    return value


def main():
    demo = os.getenv("DEMO_MODE") == "1"
    wallet = Wallet(os.getenv("WALLET_DB", "wallet.sqlite3"))
    wallet.initialize()
    server = WalletHTTPServer(
        (os.getenv("BIND_HOST", "127.0.0.1"), int(os.getenv("PORT", "8080"))), wallet,
        psp_secret=configured_secret("PSP_SECRET", demo), game_token=configured_secret("GAME_TOKEN", demo),
        demo=demo, secure_cookie=os.getenv("SECURE_COOKIE") == "1",
    )
    logging.basicConfig(level=logging.INFO)
    logging.info("Wallet listening on %s:%s", *server.server_address)
    with server:
        server.serve_forever()


if __name__ == "__main__":
    main()
