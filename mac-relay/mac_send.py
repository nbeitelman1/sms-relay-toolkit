#!/usr/bin/env python3
"""mac_send.py — approval-gated message sender via the Mac's Messages app.

Sends through Messages on the Mac (AppleScript over SSH): iMessage
service first, SMS-forwarding service as fallback (or forced with
--service). Sending is IMPOSSIBLE without the owner's approval,
enforced in code:

  GATE — both required, no exceptions, no other code path sends:
   1. The --approved flag on the command line, AND
   2. A fresh one-time approval nonce: a JSON file in approvals/ created by
      the calling agent ONLY after the owner approves a draft. The file
      contains the exact recipient and the SHA-256 of the exact body:
        {"to": "<recipient>", "body_sha256": "<hex>",
         "created_epoch": <unix ts>, "nonce": "<random id>"}
      The nonce must be <= 10 minutes old. If the recipient or body differs
      from the approved draft in any byte, the hash mismatches and the send
      is refused. On a real send the nonce is consumed (deleted) BEFORE the
      send fires — one approval, one message, ever.
  This program can validate and consume nonces but can NEVER create one.

  --dry-run validates the gate and the draft, then stops before any
  AppleScript runs. A dry run does NOT consume the nonce.

After a real send, success is reported ONLY from evidence: the new
is_from_me row must appear in chat.db with the exact body (polled up to
30s). The AppleScript exit code alone is never trusted.

Exit codes: 0 sent+verified (or dry-run OK) · 2 gate refusal ·
3 send fired but verification failed · 1 infrastructure error.
Message bodies are never printed to stdout/stderr.
"""

import argparse
import hashlib
import os
import json
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
APPROVALS_DIR = HERE / "approvals"
NONCE_TTL_S = 600  # 10 minutes
VERIFY_TIMEOUT_S = 30
SSH_BASE = ["ssh", "-F", str(Path.home() / ".ssh" / "config"),
            "-o", "ConnectTimeout=30", "-o", "BatchMode=yes", os.environ.get("MAC_RELAY_SSH_HOST", "macbook")]

sys.path.insert(0, str(HERE))
from mac_relay_poll import run_remote_sql  # noqa: E402  (shared chat.db reader)


def body_hash(body: str) -> str:
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def find_nonce(to: str, body: str, consume: bool) -> tuple[bool, str]:
    """Validate (and optionally consume) an approval nonce.

    Returns (ok, reason). Expired nonce files encountered are deleted as
    housekeeping. A nonce matches only on exact recipient + exact body hash.
    """
    if not APPROVALS_DIR.is_dir():
        return False, "no approvals directory — no nonce exists"
    want = body_hash(body)
    now = time.time()
    saw_recipient = False
    saw_expired_match = False
    candidates = sorted(APPROVALS_DIR.glob("*.json"),
                          key=lambda p: p.stat().st_mtime, reverse=True)
    for path in candidates:
        try:
            data = json.loads(path.read_text())
            n_to = data["to"]
            n_hash = data["body_sha256"]
            n_created = float(data["created_epoch"])
        except Exception:
            continue  # malformed file — not a valid nonce, ignore
        expired = (now - n_created) > NONCE_TTL_S
        if expired:
            path.unlink(missing_ok=True)
            if n_to == to and n_hash == want:
                saw_expired_match = True
            continue
        if n_to == to:
            saw_recipient = True
            if n_hash == want:
                if consume:
                    path.unlink(missing_ok=True)
                return True, f"nonce {path.name} validated"
    if saw_expired_match:
        return False, "approval nonce expired (>10 min old) — re-approval required"
    if saw_recipient:
        return False, "nonce exists for this recipient but the body differs from the approved draft"
    return False, "no matching approval nonce (owner approval required)"


def applescript_escape(s: str) -> str:
    return s.replace("\\", "\\\\").replace('"', '\\"')


def applescript_string(s: str) -> str:
    """Build an AppleScript string expression, handling newlines via return."""
    parts = s.replace("\r\n", "\n").split("\n")
    return " & return & ".join(f'"{applescript_escape(p)}"' for p in parts)


def build_applescript(to: str, body: str, service: str) -> str:
    branches = []
    order = ["iMessage", "SMS"] if service == "auto" else \
            ["iMessage"] if service == "imessage" else ["SMS"]
    for svc in order:
        branches.append(f"""
    if not sentOk then
        try
            set svcRef to first service whose service type = {svc}
            set budRef to participant theRecipient of svcRef
            send theBody to budRef
            set sentOk to true
        end try
    end if""")
    return f"""set theRecipient to {applescript_string(to)}
set theBody to {applescript_string(body)}
tell application "Messages"
    set sentOk to false
{''.join(branches)}
    if not sentOk then error "mac_send: no Messages service could send to recipient"
end tell
"""


def fire_applescript(script: str) -> tuple[int, str]:
    remote_path = f"/tmp/mac_send_{int(time.time())}.applescript"
    remote = (f"cat > {remote_path} && osascript {remote_path}; "
              f"RC=$?; rm -f {remote_path}; exit $RC")
    proc = subprocess.run(SSH_BASE + [remote], input=script,
                          capture_output=True, text=True, timeout=90)
    return proc.returncode, (proc.stderr or "").strip()


def verify_sent(to: str, body: str, pre_max_rowid: int, send_epoch: float) -> dict | None:
    """Poll chat.db for the new is_from_me row with the exact body."""
    sql = f"""
SELECT m.ROWID AS rowid,
       CAST(m.date/1000000000 + 978307200 AS INTEGER) AS epoch,
       m.service AS service, m.text AS text
FROM message m
WHERE m.ROWID > {pre_max_rowid} AND m.is_from_me = 1
ORDER BY m.ROWID ASC;
"""
    deadline = time.time() + VERIFY_TIMEOUT_S
    while time.time() < deadline:
        out = run_remote_sql(sql)
        rows = json.loads(out) if out.strip() else []
        for r in rows:
            if r["text"] == body and int(r["epoch"]) >= int(send_epoch) - 10:
                return r
        time.sleep(2)
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description="Send a message via the Mac's Messages app (tap-to-send gated).")
    ap.add_argument("--to", required=True, help="recipient handle (phone or email), exactly as approved")
    ap.add_argument("--body", required=True, help="message body, exactly as approved")
    ap.add_argument("--approved", action="store_true",
                    help="required: asserts the owner approved this exact draft")
    ap.add_argument("--service", choices=["auto", "imessage", "sms"], default="auto")
    ap.add_argument("--dry-run", action="store_true",
                    help="validate the gate only; never sends; does not consume the nonce")
    args = ap.parse_args()

    if not args.to.strip() or not args.body:
        print("mac_send: refusal: empty recipient or body", file=sys.stderr)
        return 2

    # GATE part 1: explicit flag.
    if not args.approved:
        print("mac_send: refusal: --approved flag missing (owner approval required)",
              file=sys.stderr)
        return 2

    # GATE part 2: fresh one-time nonce matching recipient + body hash.
    # Dry runs validate without consuming; real sends consume before firing.
    ok, reason = find_nonce(args.to, args.body, consume=not args.dry_run)
    if not ok:
        print(f"mac_send: refusal: {reason}", file=sys.stderr)
        return 2

    if args.dry_run:
        print(f"DRY-RUN OK to={args.to} body_sha256={body_hash(args.body)[:12]}… "
              f"gate validated ({reason}); nonce NOT consumed; nothing sent")
        return 0

    # Real send. Nonce is already consumed (deleted) at this point.
    try:
        out = run_remote_sql(
            "SELECT COALESCE(MAX(ROWID), 0) AS max_rowid FROM message;")
        pre_max = int(json.loads(out)[0]["max_rowid"])
    except Exception as e:
        print(f"mac_send: error: pre-send chat.db read failed: {e}", file=sys.stderr)
        return 1

    send_epoch = time.time()
    script = build_applescript(args.to, args.body, args.service)
    try:
        rc, err = fire_applescript(script)
    except Exception as e:
        print(f"mac_send: error: send transport failed: {e}", file=sys.stderr)
        return 1
    if rc != 0:
        print(f"mac_send: send command failed (rc={rc}): {err[:200]} — "
              f"approval nonce already consumed; re-approval required to retry",
              file=sys.stderr)
        return 3

    # Success is decided by chat.db evidence, not the send's exit code.
    try:
        row = verify_sent(args.to, args.body, pre_max, send_epoch)
    except Exception as e:
        print(f"mac_send: error: verification read failed: {e}", file=sys.stderr)
        return 1
    if row is None:
        print(f"mac_send: UNVERIFIED — no matching is_from_me row in chat.db "
              f"within {VERIFY_TIMEOUT_S}s", file=sys.stderr)
        return 3
    print(f"SEND VERIFIED rowid={row['rowid']} epoch={row['epoch']} "
          f"service={row['service']} to={args.to}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
