#!/usr/bin/env python3
"""mac_relay_poll.py — Mac-native message relay reader (proof component).

Reads the Messages database (~/Library/Messages/chat.db) on a Mac over
SSH and appends new messages to mac-inbox.jsonl next to this script. Can
run alongside the Shortcut+tunnel relay (server.py); it does not touch
that relay's server or database.

The SSH host is the alias MAC_RELAY_SSH_HOST (default "macbook") from
your ~/.ssh/config. Timestamps are rendered in RELAY_TZ (default UTC).

State: state.json in this folder holds {"watermark": <last ROWID seen>}.
  - First run with no state: initializes the watermark to the Mac's current
    max message ROWID (no backfill flood) and reports 0 new.
  - --init-from <rowid>: sets the watermark to <rowid> first, then polls
    (extracts everything with ROWID > <rowid>). Use for a deliberate
    backfill window.
  - Normal runs: extract ROWID > watermark, append to mac-inbox.jsonl,
    then advance the watermark.

Output discipline: the summary line reports counts / ROWID range / time
range only. Message body text is NEVER printed to stdout or stderr; bodies
land only in mac-inbox.jsonl (the feed's own data file).

Failure behavior: any SSH or sqlite failure exits nonzero with the error on
stderr and leaves state.json untouched.
"""

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from relay_enrich import enrich

HERE = Path(__file__).resolve().parent
STATE_PATH = HERE / "state.json"
INBOX_PATH = HERE / "mac-inbox.jsonl"
ET = ZoneInfo(os.environ.get("RELAY_TZ", "UTC"))
SSH_BASE = ["ssh", "-F", str(Path.home() / ".ssh" / "config"),
            "-o", "ConnectTimeout=30", os.environ.get("MAC_RELAY_SSH_HOST", "macbook")]
SSH_TIMEOUT_S = 120

QUERY = """
SELECT m.ROWID AS rowid,
       CAST(m.date/1000000000 + 978307200 AS INTEGER) AS epoch,
       CASE WHEN m.is_from_me = 1 THEN 'ME' ELSE COALESCE(h.id, '') END AS sender,
       m.service AS service,
       m.is_from_me AS is_from_me,
       m.text AS text,
       c.chat_identifier AS chat_identifier,
       c.display_name AS chat_name,
       (SELECT group_concat(h2.id, ',')
        FROM chat_handle_join chj
        JOIN handle h2 ON h2.ROWID = chj.handle_id
        WHERE chj.chat_id = c.ROWID) AS participants
FROM message m
LEFT JOIN handle h ON h.ROWID = m.handle_id
LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID
LEFT JOIN chat c ON c.ROWID = cmj.chat_id
WHERE m.ROWID > {watermark}
ORDER BY m.ROWID ASC;
"""

MAX_ROWID_QUERY = "SELECT COALESCE(MAX(ROWID), 0) AS max_rowid FROM message;"


def run_remote_sql(sql: str) -> str:
    """Run sqlite3 -json on the Mac's chat.db; return stdout or raise.

    SQL goes over stdin: ssh re-joins argv through the remote shell, which
    mangles parentheses/quotes in argv-passed SQL. Stdin is byte-exact.
    """
    cmd = SSH_BASE + ["sqlite3", "-json", "~/Library/Messages/chat.db"]
    try:
        proc = subprocess.run(cmd, input=sql, capture_output=True, text=True,
                              timeout=SSH_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"ssh/sqlite timed out after {SSH_TIMEOUT_S}s")
    if proc.returncode != 0:
        raise RuntimeError(
            f"ssh/sqlite failed (rc={proc.returncode}): {proc.stderr.strip()[:300]}")
    return proc.stdout


def load_watermark() -> int | None:
    if STATE_PATH.exists():
        try:
            return int(json.loads(STATE_PATH.read_text())["watermark"])
        except Exception as e:
            raise RuntimeError(f"state.json unreadable: {e}")
    return None


def save_watermark(watermark: int) -> None:
    tmp = STATE_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps({"watermark": watermark}) + "\n")
    tmp.replace(STATE_PATH)


def main() -> int:
    ap = argparse.ArgumentParser(description="Poll the Mac's Messages DB for new messages.")
    ap.add_argument("--init-from", type=int, default=None, metavar="ROWID",
                    help="set the watermark to ROWID before polling (backfill window)")
    args = ap.parse_args()

    try:
        watermark = load_watermark()

        if args.init_from is not None:
            watermark = args.init_from
        elif watermark is None:
            # First run, no explicit start: initialize at current max ROWID.
            out = run_remote_sql(MAX_ROWID_QUERY)
            watermark = int(json.loads(out)[0]["max_rowid"])
            save_watermark(watermark)
            print(f"initialized watermark={watermark} new=0")
            return 0

        out = run_remote_sql(QUERY.format(watermark=watermark))
        rows = json.loads(out) if out.strip() else []

        records = []
        for r in rows:
            epoch = int(r["epoch"])
            dt_et = datetime.fromtimestamp(epoch, ET).isoformat()
            enr = enrich(r["sender"], bool(r["is_from_me"]),
                         r.get("chat_identifier"), r.get("chat_name"),
                         r.get("participants"))
            records.append({
                "rowid": int(r["rowid"]),
                "epoch": epoch,
                "datetime_local": dt_et,
                "from": r["sender"],
                "from_name": enr["from_name"],
                "service": r["service"],
                "is_from_me": bool(r["is_from_me"]),
                "text": r["text"],
                "chat_id": enr["chat_id"],
                "chat_label": enr["chat_label"],
            })

        if records:
            with INBOX_PATH.open("a", encoding="utf-8") as f:
                for rec in records:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            new_watermark = records[-1]["rowid"]
            save_watermark(new_watermark)
            print(f"new={len(records)} rowids={records[0]['rowid']}..{new_watermark} "
                  f"window={records[0]['datetime_local']}..{records[-1]['datetime_local']}")
        else:
            print(f"new=0 watermark={watermark}")
        return 0

    except RuntimeError as e:
        print(f"mac_relay_poll: error: {e}", file=sys.stderr)
        return 1
    except Exception as e:  # parse errors etc. — still fail clean, state untouched
        print(f"mac_relay_poll: error: unexpected: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
