#!/usr/bin/env python3
"""
SMS relay inbox — stdlib only, no dependencies.

Receives message JSON POSTed by an iOS Shortcuts automation and stores it
in SQLite. A poller (Muse) reads new messages via GET /messages.

Run:
    SMS_RELAY_SECRET=<long random string> python3 server.py [port]

Expose it to your iPhone with Cloudflare Tunnel or ngrok:
    cloudflared tunnel --url http://localhost:8765
"""

import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "sms.db")
SECRET = os.environ.get("SMS_RELAY_SECRET", "")
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("PORT", "8765"))

if not SECRET:
    sys.exit("ERROR: set SMS_RELAY_SECRET env var first (e.g. `openssl rand -hex 32`).")


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS messages (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               sender TEXT NOT NULL,
               body TEXT NOT NULL,
               received_at TEXT,
               ingested_at TEXT DEFAULT (datetime('now'))
           )"""
    )
    cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()]
    if "direction" not in cols:
        conn.execute(
            "ALTER TABLE messages ADD COLUMN direction TEXT NOT NULL DEFAULT 'in'"
        )
    if "recipient" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN recipient TEXT")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS alert_events (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               created_epoch REAL NOT NULL,
               amount TEXT NOT NULL,
               sign TEXT NOT NULL,
               last4 TEXT NOT NULL,
               account_name TEXT NOT NULL,
               merchant TEXT NOT NULL DEFAULT '',
               line TEXT NOT NULL,
               paired_id INTEGER,
               reported_epoch REAL
           )"""
    )
    return conn


# ---------------------------------------------------------------------------
# Bank-alert decision engine.
#
# A phone shortcut POSTs each bank alert text to /alert-decide and simply
# sends the account holder whatever lines come back. All pairing/dedup
# state lives here, server-side, so concurrent shortcut runs can never
# race on a shared file. A non-purchase alert with no pair yet returns a
# hold_id; the shortcut waits a few minutes and POSTs /alert-check, which
# then releases the plain line if the event is still unpaired (or nothing,
# if its pair already reported it).
#
# Account nicknames (last-4 -> friendly name) are NOT hardcoded: copy
# account-nicknames.example.json to account-nicknames.json next to this
# file and fill in your own, or set ACCOUNT_NICKNAMES_JSON to a JSON
# object string. Unknown last-4s fall back to "Account <last4>".
# ---------------------------------------------------------------------------

def _load_nicknames():
    raw = os.environ.get("ACCOUNT_NICKNAMES_JSON", "")
    if raw:
        try:
            return {str(k): str(v) for k, v in json.loads(raw).items()}
        except Exception:
            print("[alert] ACCOUNT_NICKNAMES_JSON is not valid JSON; ignoring",
                  flush=True)
    path = os.path.join(BASE_DIR, "account-nicknames.json")
    if os.path.exists(path):
        try:
            with open(path) as f:
                return {str(k): str(v) for k, v in json.load(f).items()}
        except Exception:
            print("[alert] account-nicknames.json unreadable; ignoring",
                  flush=True)
    return {}


NICKNAMES = _load_nicknames()

PAIR_WINDOW_S = 600     # halves of one transfer must land within 10 minutes
DEDUP_WINDOW_S = 90     # Some banks re-send the same event in variant wordings
HOLD_S = 120            # a lone alert is released after ~2 minutes (long enough for transfer halves to pair)

import re
import time

_AMOUNT_RE = re.compile(r"\$[0-9,]+\.[0-9]{2}")
_DIGITS_RE = re.compile(r"(?<=ending in )[0-9]{4}")
_MERCHANT_RES = [
    re.compile(r"(?<=purchase from ).+?(?= was)", re.IGNORECASE),
    re.compile(r"(?<=ending in [0-9]{4} from ).+?(?=\.)", re.IGNORECASE),
    re.compile(r"(?<=, by ).+?(?=\.)", re.IGNORECASE),
]
# External-source format, e.g. "You received a deposit of $1.75 into your
# account ending in 0001 at PAYMENT APP*J DOE." Money arriving from (or
# named with) an outside source can never be half of an internal transfer,
# so these send instantly with the plain line instead of being held.
_SOURCE_RE = re.compile(r"(?<=ending in [0-9]{4} at ).+?(?=\.)", re.IGNORECASE)


def parse_bank_alert(text):
    low = text.lower()
    m = _AMOUNT_RE.search(text)
    d = _DIGITS_RE.search(text)
    if not m or not d:
        return None
    amount = m.group(0)
    last4 = d.group(0)
    sign = "+" if ("deposit" in low or "received" in low) else "-"
    merchant = ""
    for rx in _MERCHANT_RES:
        mm = rx.search(text)
        if mm:
            merchant = mm.group(0).strip()
            break
    external = False
    if not merchant:
        sm = _SOURCE_RE.search(text)
        if sm:
            # Named external source: store it in the merchant slot so the
            # event is excluded from pairing/dedup/flush (it is complete on
            # its own and sends instantly), but keep the plain line format.
            merchant = sm.group(0).strip()
            external = True
    name = NICKNAMES.get(last4, f"Account {last4}")
    if merchant and not external:
        line = f"\U0001F6D2 Purchase from {name} for {amount} at {merchant}"
    elif sign == "+":
        line = f"\U0001F4B0 {amount} into {name} (\u2026{last4})"
    else:
        line = f"\U0001F4B0 {amount} out of {name} (\u2026{last4})"
    return {"amount": amount, "sign": sign, "last4": last4,
            "account_name": name, "merchant": merchant, "line": line,
            "external": external}


def alert_decide(text):
    """Returns {"send": [lines], "hold_id": id|None}."""
    now = time.time()
    ev = parse_bank_alert(text)
    conn = get_db()
    try:
        if ev is None:
            # Unknown wording: never drop an alert — forward it raw.
            return {"send": [text], "hold_id": None}

        # Duplicate variant of a very recent event (some banks send the
        # same deposit/withdrawal in two wordings seconds apart). Purchases are
        # exempt: two identical real purchases must both go out.
        if not ev["merchant"]:
            dup = conn.execute(
                "SELECT id FROM alert_events WHERE last4=? AND amount=? "
                "AND sign=? AND merchant='' AND created_epoch > ? "
                "ORDER BY id DESC LIMIT 1",
                (ev["last4"], ev["amount"], ev["sign"], now - DEDUP_WINDOW_S),
            ).fetchone()
            if dup:
                print(f"[alert] duplicate of event {dup[0]}, suppressed",
                      flush=True)
                return {"send": [], "hold_id": None}

        cur = conn.execute(
            "INSERT INTO alert_events (created_epoch, amount, sign, last4, "
            "account_name, merchant, line) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (now, ev["amount"], ev["sign"], ev["last4"],
             ev["account_name"], ev["merchant"], ev["line"]),
        )
        ev_id = cur.lastrowid

        send = []
        hold_id = None

        if ev["merchant"]:
            # A purchase is a single-text event: send instantly.
            conn.execute(
                "UPDATE alert_events SET reported_epoch=? WHERE id=?",
                (now, ev_id))
            send.append(ev["line"])
        else:
            # Look for the other half of a transfer.
            partner = conn.execute(
                "SELECT id, sign, account_name FROM alert_events "
                "WHERE id != ? AND amount=? AND sign != ? AND last4 != ? "
                "AND merchant='' AND paired_id IS NULL "
                "AND reported_epoch IS NULL AND created_epoch > ? "
                "ORDER BY id ASC LIMIT 1",
                (ev_id, ev["amount"], ev["sign"], ev["last4"],
                 now - PAIR_WINDOW_S),
            ).fetchone()
            if partner:
                p_id, p_sign, p_name = partner
                if ev["sign"] == "+":
                    frm, to = p_name, ev["account_name"]
                else:
                    frm, to = ev["account_name"], p_name
                conn.execute(
                    "UPDATE alert_events SET paired_id=?, reported_epoch=? "
                    "WHERE id=?", (ev_id, now, p_id))
                conn.execute(
                    "UPDATE alert_events SET paired_id=?, reported_epoch=? "
                    "WHERE id=?", (p_id, now, ev_id))
                send.append(
                    f"\U0001F501 Transfer of {ev['amount']} "
                    f"from {frm} to {to}")
                print(f"[alert] paired events {p_id}+{ev_id}", flush=True)
                hold_id = None
            else:
                hold_id = ev_id

        # Flush any other held events whose hold has expired, so a lone
        # alert is never stranded if its own check call never comes.
        stale = conn.execute(
            "SELECT id, line FROM alert_events WHERE id != ? "
            "AND paired_id IS NULL AND reported_epoch IS NULL "
            "AND merchant='' AND created_epoch < ?",
            (ev_id, now - HOLD_S),
        ).fetchall()
        for s_id, s_line in stale:
            conn.execute(
                "UPDATE alert_events SET reported_epoch=? WHERE id=?",
                (now, s_id))
            send.append(s_line)
            print(f"[alert] flushed stale event {s_id}", flush=True)

        conn.commit()
        return {"send": send, "hold_id": hold_id}
    finally:
        conn.close()


def alert_check(hold_id):
    """Release a held event's line once its hold expires."""
    now = time.time()
    conn = get_db()
    try:
        row = conn.execute(
            "SELECT created_epoch, line, paired_id, reported_epoch "
            "FROM alert_events WHERE id=?", (hold_id,)).fetchone()
        if not row:
            return {"send": []}
        created, line, paired_id, reported = row
        if reported is not None or paired_id is not None:
            return {"send": []}  # its pair already sent the transfer line
        if now - created >= HOLD_S:
            conn.execute(
                "UPDATE alert_events SET reported_epoch=? WHERE id=?",
                (now, hold_id))
            conn.commit()
            return {"send": [line]}
        return {"send": [], "retry_after_s": int(HOLD_S - (now - created))}
    finally:
        conn.close()


class Handler(BaseHTTPRequestHandler):
    server_version = "SmsRelay/1.0"

    def _authorized(self, query):
        header_secret = self.headers.get("X-Webhook-Secret", "")
        query_secret = query.get("secret", [""])[0]
        return header_secret == SECRET or query_secret == SECRET

    def _send_json(self, status, obj):
        print(f"[req] {self.command} {self.path} -> {status}", flush=True)
        data = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path not in ("/ingest", "/alert-decide", "/alert-check"):
            return self._send_json(404, {"ok": False, "error": "not found"})
        if not self._authorized(parse_qs(parsed.query)):
            return self._send_json(401, {"ok": False, "error": "unauthorized"})

        try:
            length = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(length) if length > 0 else b""
        except Exception:
            raw = b""
        print(f"[payload] len={len(raw)} ct={self.headers.get('Content-Type')} "
              f"body={raw[:300]!r}", flush=True)
        try:
            payload = json.loads(raw or b"{}")
        except Exception:
            return self._send_json(400, {"ok": False, "error": "invalid json"})

        if parsed.path == "/alert-decide":
            text = str(payload.get("text", ""))
            if not text:
                return self._send_json(400, {"ok": False, "error": "empty text"})
            result = alert_decide(text)
            print(f"[alert] decide -> send={len(result['send'])} "
                  f"hold={result['hold_id']}", flush=True)
            return self._send_json(200, result)

        if parsed.path == "/alert-check":
            try:
                hold_id = int(payload.get("hold_id", 0))
            except Exception:
                hold_id = 0
            result = alert_check(hold_id)
            print(f"[alert] check {hold_id} -> send={len(result['send'])}",
                  flush=True)
            return self._send_json(200, result)

        sender = str(payload.get("sender", "unknown"))
        body = str(payload.get("body", "") or payload.get("content", ""))
        received_at = str(payload.get("received_at", ""))
        direction = str(payload.get("direction", "in")).lower()
        if direction not in ("in", "out"):
            direction = "in"
        recipient = str(payload.get("recipient", ""))
        if not body:
            # Attachment-only messages (photos/media with no text) arrive
            # with empty content. Store a placeholder instead of rejecting:
            # a 400 makes the phone's backfill shortcut error on every
            # photo-only message in the history (131 rejects, Oct 23 2026).
            body = "[attachment - no text]"

        conn = get_db()
        # Cross-direction guard (Oct 23, 2026): the phone's sent-sweep
        # sometimes posts INCOMING messages stamped as sent — its
        # "Is From Me" filter does not always bind. The same message
        # object carries the same body and the same full timestamp,
        # while a genuine send/forward is a distinct object stamped
        # seconds apart, so an exact (body, received_at) twin in the
        # opposite direction is the same message, not a new one. Only
        # applies to full timestamps (length > 10); date-only backfill
        # rows keep the old behavior.
        if received_at and len(received_at) > 10:
            if direction == "out":
                twin = conn.execute(
                    "SELECT id FROM messages WHERE direction = 'in' "
                    "AND TRIM(body) = TRIM(?) AND received_at = ? "
                    "ORDER BY id DESC LIMIT 1",
                    (body, received_at),
                ).fetchone()
                if twin:
                    conn.close()
                    print(f"[ingest] cross-deduped out id={twin[0]}",
                          flush=True)
                    return self._send_json(
                        200, {"ok": True, "id": twin[0], "deduped": True})
            else:
                # Live incoming wins: drop a mislabeled sent-copy that a
                # sweep pass stored moments earlier.
                conn.execute(
                    "DELETE FROM messages WHERE direction = 'out' "
                    "AND TRIM(body) = TRIM(?) AND received_at = ?",
                    (body, received_at),
                )
                conn.commit()
        if direction == "out":
            # The phone's sent-sweep re-reports a trailing window on every
            # run; collapse repeats of the same (recipient, body) within 2h.
            # When the phone supplies the message's real send time
            # (received_at), dedupe on it too: two identical texts sent at
            # different times are distinct messages, while a re-sweep of the
            # same message carries the same send time and still collapses.
            if received_at:
                # A real send time makes the triple (recipient, body,
                # received_at) a true identity: dedupe across all time, not
                # just the sweep window. This is what makes a full-history
                # backfill (or a re-run of one) safe — already-stored
                # messages collapse, nothing double-stores.
                row = conn.execute(
                    "SELECT id FROM messages WHERE direction = 'out' "
                    "AND recipient = ? AND body = ? AND received_at = ? "
                    "ORDER BY id DESC LIMIT 1",
                    (recipient, body, received_at),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT id FROM messages WHERE direction = 'out' "
                    "AND recipient = ? AND body = ? "
                    "AND ingested_at >= datetime('now', '-2 hours') "
                    "ORDER BY id DESC LIMIT 1",
                    (recipient, body),
                ).fetchone()
            if row:
                conn.close()
                print(f"[ingest] deduped out id={row[0]}", flush=True)
                return self._send_json(
                    200, {"ok": True, "id": row[0], "deduped": True})
        elif direction == "in" and received_at:
            # Backfill safety for incoming history: when the phone supplies
            # the message's real received time, (sender, body, received_at)
            # is a true identity — dedupe across all time so re-posting
            # already-stored incoming messages collapses instead of
            # duplicating the inbox. Live posts without a timestamp keep
            # the old no-dedupe behavior exactly.
            row = conn.execute(
                "SELECT id FROM messages WHERE direction = 'in' "
                "AND sender = ? AND body = ? AND received_at = ? "
                "ORDER BY id DESC LIMIT 1",
                (sender, body, received_at),
            ).fetchone()
            if row:
                conn.close()
                print(f"[ingest] deduped in id={row[0]}", flush=True)
                return self._send_json(
                    200, {"ok": True, "id": row[0], "deduped": True})
        cur = conn.execute(
            "INSERT INTO messages (sender, body, received_at, direction, "
            "recipient) VALUES (?, ?, ?, ?, ?)",
            (sender, body, received_at, direction, recipient),
        )
        conn.commit()
        msg_id = cur.lastrowid
        conn.close()
        print(f"[ingest] id={msg_id} sender={sender!r} dir={direction} "
              f"len={len(body)}", flush=True)
        self._send_json(200, {"ok": True, "id": msg_id})

    def do_GET(self):
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)
        if parsed.path == "/ping":
            # --- Bot ping endpoint ---
            # An automation or bot opens this URL in a browser when it
            # finishes a task. The ping is stored in the same messages
            # table as the phone's forwarded texts, so the existing relay
            # poller surfaces it to the consumer exactly like a text
            # message. GET (not POST) because a bot browser can open a
            # URL but cannot be relied on to POST a JSON body. Auth is
            # the same shared secret as /messages. This section is
            # additive only: no existing text-relay behavior changes.
            if not self._authorized(query):
                return self._send_json(401, {"ok": False,
                                             "error": "unauthorized"})
            sender = str(query.get("sender", ["Bot"])[0])[:80]
            body = str(query.get("body", query.get("msg", [""]))[0])[:600]
            if not body:
                body = "[bot ping - no detail]"
            received_at = datetime.now(timezone.utc).isoformat(
                timespec="seconds")
            conn = get_db()
            cur = conn.execute(
                "INSERT INTO messages (sender, body, received_at, "
                "direction, recipient) VALUES (?, ?, ?, 'in', '')",
                (sender, body, received_at),
            )
            conn.commit()
            msg_id = cur.lastrowid
            conn.close()
            print(f"[ping] id={msg_id} sender={sender!r} "
                  f"len={len(body)}", flush=True)
            return self._send_json(200, {"ok": True, "id": msg_id})
        if parsed.path == "/messages":
            if not self._authorized(query):
                return self._send_json(401, {"ok": False, "error": "unauthorized"})
            try:
                since_id = int(query.get("since_id", ["0"])[0])
            except ValueError:
                since_id = 0
            conn = get_db()
            rows = conn.execute(
                "SELECT id, sender, body, received_at, ingested_at, direction, "
                "recipient FROM messages "
                "WHERE id > ? ORDER BY id ASC LIMIT 500",
                (since_id,),
            ).fetchall()
            conn.close()
            messages = [
                {"id": r[0], "sender": r[1], "body": r[2],
                 "received_at": r[3], "ingested_at": r[4],
                 "direction": r[5], "recipient": r[6]}
                for r in rows
            ]
            return self._send_json(200, {"messages": messages})
        if parsed.path == "/health":
            return self._send_json(200, {"ok": True})
        return self._send_json(404, {"ok": False, "error": "not found"})

    def log_message(self, *args):  # quieter logs; ingest prints its own line
        pass


if __name__ == "__main__":
    get_db().close()
    print(f"SMS relay listening on :{PORT} (db: {DB_PATH})", flush=True)
    HTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
