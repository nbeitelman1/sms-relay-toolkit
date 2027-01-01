#!/usr/bin/env python3
"""mac_relay_watch.py — real-time Mac-native message relay watcher.

Keeps ONE persistent SSH connection to the Mac and runs a
remote shell loop on the Mac that polls ~/Library/Messages/chat.db locally
every ~1s and streams new messages (one JSON object per line) back over the
same connection. New rows are appended to mac-inbox.jsonl immediately
(flush + fsync per batch) and the shared watermark in state.json advances —
the same files mac_relay_poll.py uses, so the one-shot poller and this
watcher are interchangeable views of one feed.

Why this shape (see DESIGN.md): a fresh SSH handshake through the tailnet
proxy costs ~2s, so per-query connections can't hit a few-seconds latency.
One long-lived connection + a Mac-local 1s loop lands messages in
mac-inbox.jsonl typically ~1-2s after they appear in chat.db.

Self-healing: if the SSH connection drops, the watcher reconnects with
backoff (2s → 30s cap), resumes from the state.json watermark, and dedupes
by ROWID, so a reconnect never duplicates or loses messages. The remote
loop's watermark advance is race-free: it snapshots MAX(ROWID) first, then
emits only rows in (watermark, snapshot].

Logging: watch.log next to this script (also echoed to stderr). Log lines
carry counts, ROWIDs, and latency deltas ONLY — never message bodies.

Usage: python3 mac_relay_watch.py [--interval 1] [--foreground]
Runs until SIGINT/SIGTERM. Single instance enforced via watch.lock.
"""

import argparse
import fcntl
import json
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from relay_enrich import enrich

HERE = Path(__file__).resolve().parent
STATE_PATH = HERE / "state.json"
INBOX_PATH = HERE / "mac-inbox.jsonl"
LOG_PATH = HERE / "watch.log"
LOCK_PATH = HERE / "watch.lock"
ET = ZoneInfo(os.environ.get("RELAY_TZ", "UTC"))
SSH_BASE = ["ssh", "-F", str(Path.home() / ".ssh" / "config"),
            "-o", "ConnectTimeout=30", "-o", "BatchMode=yes",
            "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
            os.environ.get("MAC_RELAY_SSH_HOST", "macbook")]

# Remote loop executed by `sh -s -- <watermark>` on the Mac (script via stdin).
# Emits one json_object per line for each new message. The MAX(ROWID)
# snapshot is taken BEFORE the batch select, and the batch is bounded by it,
# so a message landing mid-iteration is never skipped — it waits one tick.
REMOTE_LOOP = r"""
DB="$HOME/Library/Messages/chat.db"
W="$1"
while true; do
  M=$(sqlite3 "$DB" "SELECT COALESCE(MAX(ROWID), 0) FROM message;")
  if [ -n "$M" ] && [ "$M" -gt "$W" ] 2>/dev/null; then
    sqlite3 "$DB" "SELECT json_object('rowid', m.ROWID, 'epoch', CAST(m.date/1000000000 + 978307200 AS INTEGER), 'sender', CASE WHEN m.is_from_me = 1 THEN 'ME' ELSE COALESCE(h.id, '') END, 'service', m.service, 'is_from_me', m.is_from_me, 'text', m.text, 'chat_identifier', c.chat_identifier, 'chat_name', c.display_name, 'participants', (SELECT group_concat(h2.id, ',') FROM chat_handle_join chj JOIN handle h2 ON h2.ROWID = chj.handle_id WHERE chj.chat_id = c.ROWID)) FROM message m LEFT JOIN handle h ON h.ROWID = m.handle_id LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID LEFT JOIN chat c ON c.ROWID = cmj.chat_id WHERE m.ROWID > $W AND m.ROWID <= $M ORDER BY m.ROWID;"
    W="$M"
  fi
  sleep __INTERVAL__
done
"""

_stop = False


def now_local() -> str:
    return datetime.now(ET).isoformat(timespec="milliseconds")


def log(msg: str) -> None:
    line = f"{now_local()} {msg}"
    with LOG_PATH.open("a", encoding="utf-8") as f:
        f.write(line + "\n")
    print(line, file=sys.stderr, flush=True)


def load_watermark() -> int:
    if STATE_PATH.exists():
        return int(json.loads(STATE_PATH.read_text())["watermark"])
    return 0


def save_watermark(watermark: int) -> None:
    tmp = STATE_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps({"watermark": watermark}) + "\n")
    tmp.replace(STATE_PATH)


def append_records(records: list[dict]) -> None:
    with INBOX_PATH.open("a", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def run_connection(watermark: int, interval: int) -> int:
    """Run one SSH connection until it dies. Returns the final watermark."""
    script = REMOTE_LOOP.replace("__INTERVAL__", str(interval))
    cmd = SSH_BASE + ["sh", "-s", "--", str(watermark)]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, bufsize=1)

    def drain_stderr() -> None:
        for line in proc.stderr:
            line = line.strip()
            if line:
                log(f"ssh-stderr: {line[:200]}")

    t = threading.Thread(target=drain_stderr, daemon=True)
    t.start()

    # Feed the loop script, then close stdin so sh executes it in full.
    proc.stdin.write(script)
    proc.stdin.close()
    log(f"connected watermark={watermark} interval={interval}s")

    assert proc.stdout is not None
    for line in proc.stdout:
        if _stop:
            break
        line = line.strip()
        if not line:
            continue
        try:
            r = json.loads(line)
            rowid = int(r["rowid"])
        except Exception:
            log(f"skip unparsable line ({len(line)} chars)")
            continue
        if rowid <= watermark:
            continue  # reconnect overlap — already have it
        epoch = int(r["epoch"])
        enr = enrich(r["sender"], bool(r["is_from_me"]),
                     r.get("chat_identifier"), r.get("chat_name"),
                     r.get("participants"))
        rec = {
            "rowid": rowid,
            "epoch": epoch,
            "datetime_local": datetime.fromtimestamp(epoch, ET).isoformat(),
            "from": r["sender"],
            "from_name": enr["from_name"],
            "service": r["service"],
            "is_from_me": bool(r["is_from_me"]),
            "text": r["text"],
            "chat_id": enr["chat_id"],
            "chat_label": enr["chat_label"],
        }
        append_records([rec])
        watermark = rowid
        save_watermark(watermark)
        delta = time.time() - epoch
        log(f"extract rowid={rowid} service={rec['service']} "
            f"from_me={rec['is_from_me']} latency_s={delta:.2f}")
    proc.wait()
    return watermark


def main() -> int:
    global _stop
    ap = argparse.ArgumentParser(description="Real-time watcher for the Mac Messages feed.")
    ap.add_argument("--interval", type=int, default=1,
                    help="remote poll interval in seconds (default 1)")
    args = ap.parse_args()

    # Single instance.
    lock_f = LOCK_PATH.open("w")
    try:
        fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("mac_relay_watch: another instance is already running", file=sys.stderr)
        return 1
    lock_f.write(str(os.getpid()))
    lock_f.flush()

    def handle_signal(signum, frame):  # noqa: ARG001
        global _stop
        _stop = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    log(f"watcher start pid={os.getpid()}")
    backoff = 2
    while not _stop:
        watermark = load_watermark()
        started = time.time()
        try:
            run_connection(watermark, args.interval)
        except Exception as e:
            log(f"connection error: {e}")
        if _stop:
            break
        if time.time() - started > 60:
            backoff = 2  # healthy for a minute — reset backoff
        log(f"connection closed; reconnect in {backoff}s")
        for _ in range(backoff):
            if _stop:
                break
            time.sleep(1)
        backoff = min(backoff * 2, 30)
    log("watcher stop")
    return 0


if __name__ == "__main__":
    sys.exit(main())
