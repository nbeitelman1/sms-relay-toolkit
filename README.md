# sms-relay-toolkit

Relay your phone's text messages to an agent, a webhook consumer, or any
program that can poll an HTTP endpoint — and, optionally, read them
straight from a Mac's Messages database instead. Watermark-based
throughout: every component tracks the last message it has seen, so
restarts, reconnects, and backfills neither lose nor duplicate messages.

Three feeds are included. They share one record shape and can run
independently or side by side (the toolkit was built by running them in
parallel and comparing coverage):

| Feed | Source | How it works |
|---|---|---|
| **Shortcut relay** (`server.py`) | iPhone | An iOS Shortcuts automation POSTs each incoming message to a small ingest server; a poller reads new rows via `GET /messages?since_id=N`. |
| **Mac relay** (`mac-relay/`) | Mac `chat.db` | A watcher keeps one persistent SSH connection to a Mac signed into Messages and streams new rows out of `~/Library/Messages/chat.db` as they land (~1–2 s). A one-shot poller using the same watermark is included. |
| **BlueBubbles feed** (`bb_feed_client.py`) | BlueBubbles server | Connects over Socket.IO (REST-polling fallback) and appends messages in the same shape; includes a scoreboard that pairs the two local feeds and reports which one saw each message first. |

Plus:

- **Approval-gated sending** (`mac-relay/mac_send.py`) — sending through
  the Mac's Messages app is impossible without a fresh, one-time approval
  nonce that matches the exact recipient and the SHA-256 of the exact
  body. One approval, one message; success is verified from the database,
  never from an exit code.
- **Bank-alert decision engine** (in `server.py`) — parses bank alert
  texts, suppresses duplicate wordings, pairs the two halves of an
  internal transfer into a single line, and holds lone alerts briefly so
  a pair can form before anything is forwarded.
- **Watchdog** (`mac-relay/watchdog.py` + loop scripts) — a zero-token
  shell loop that checks the watcher every few minutes, restarts it when
  it dies or stalls behind the database watermark, and only escalates
  when a repair fails.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the design reasoning.

## Quick start — Shortcut relay

No dependencies — Python 3 standard library only.

```bash
SMS_RELAY_SECRET=$(openssl rand -hex 32) python3 server.py
# save that secret somewhere safe; you will need it twice
```

Expose the server to your phone over HTTPS (it listens on
`127.0.0.1:8765`):

```bash
# Cloudflare Tunnel (free)
cloudflared tunnel --url http://localhost:8765
# or: ngrok http 8765
# or: the SSH-tunnel wrapper in bin/ (see bin/tunl-tunnel.sh)
```

Then build the iPhone automation — Shortcuts → **Automation** → **+** →
**Message**:

- **Sender:** leave blank (matches everyone)
- **Message Contains:** a single blank space (catch-all workaround)
- **Run Immediately:** ON

Actions:

1. **Dictionary** with `sender` (Shortcut Input → Sender), `body`
   (Shortcut Input → Content), and `received_at` (Current Date formatted
   as ISO 8601).
2. **Get Contents of URL**: POST to `https://YOUR-PUBLIC-URL/ingest` with
   header `X-Webhook-Secret: <your SMS_RELAY_SECRET>` and the dictionary
   as the JSON body. (The server also accepts `?secret=` in the URL —
   some Shortcuts versions mishandle custom headers.)

Test:

```bash
curl -X POST https://YOUR-PUBLIC-URL/ingest \
  -H 'Content-Type: application/json' \
  -H "X-Webhook-Secret: $SMS_RELAY_SECRET" \
  -d '{"sender":"+1-555-0100","body":"hello","received_at":"2027-01-01T10:30:00"}'
# -> {"ok": true, "id": 1}
```

Your consumer polls `GET /messages?since_id=N` (same secret) and advances
its own watermark to the largest `id` it has processed.

Known limitations: attachments are not forwarded (the Shortcuts trigger
exposes no attachment object; attachment-only messages are stored with a
`[attachment - no text]` placeholder); group chats expose the individual
sender, not the group name.

## Quick start — Mac relay

Requirements: a Mac signed into Messages with your iPhone's Text Message
Forwarding (or Messages in iCloud) enabled, reachable over SSH with an
entry in your `~/.ssh/config`.

```bash
cd mac-relay
export MAC_RELAY_SSH_HOST=macbook   # your ssh alias for the Mac
export RELAY_TZ=America/New_York    # optional; default UTC
python3 mac_relay_watch.py --interval 1
```

The watcher appends new messages to `mac-inbox.jsonl` and advances the
watermark in `state.json`. First run starts from the current end of the
database (no history flood); `mac_relay_poll.py --init-from <rowid>`
backfills a chosen window. `contacts_sync.py` optionally builds a local
`contacts-cache.json` from the Mac's AddressBook so records carry contact
names; `relay_enrich.py` resolves names by exact match only — never a
guess. Run the watchdog loop alongside:

```bash
nohup bash watchdog-loop.sh >/dev/null 2>&1 &
```

Sending (optional, approval-gated): see
[`mac-relay/approvals/README.md`](mac-relay/approvals/README.md) for the
nonce format, then:

```bash
python3 mac_send.py --to +1-555-0100 --body "hello" --approved --dry-run
```

## BlueBubbles feed

Requires `python-socketio`. Set `BB_PASSWORD` (and optionally `BB_URL`,
default `http://127.0.0.1:12341` — an SSH forward to the Mac's BlueBubbles
server) and run `bb_feed_client.py`, or use `bb-feed-start.sh`, which
fetches the password from the Mac over SSH at start so it is never
written to disk here.

## Configuration

Everything is environment variables or CLI flags — no personal data in
the code:

| Variable | Used by | Meaning |
|---|---|---|
| `SMS_RELAY_SECRET` | `server.py` | Shared secret for ingest/poll auth (required) |
| `PORT` | `server.py` | Listen port (default 8765) |
| `ACCOUNT_NICKNAMES_JSON` / `account-nicknames.json` | `server.py` | Last-4 → friendly account names for the alert engine (see `account-nicknames.example.json`) |
| `MAC_RELAY_SSH_HOST` | `mac-relay/*` | SSH alias for the Mac (default `macbook`) |
| `RELAY_TZ` | `mac-relay/*`, `bb_feed_client.py` | Timezone for rendered timestamps (default UTC) |
| `BB_URL`, `BB_PASSWORD` | `bb_feed_client.py` | BlueBubbles server address and password |

Example systemd units for the Shortcut relay live in `systemd/`.

## Privacy note

The toolkit moves *your own* messages between *your own* devices. The
data files it produces (`sms.db`, `*.jsonl` feeds, `contacts-cache.json`,
state and log files) contain message content and contact details — they
are covered by `.gitignore` and should never be committed or shared.

## License

MIT — see [LICENSE](LICENSE).
