# Architecture

## The problem

A phone receives messages; an agent (or any automated consumer) on
another machine wants to triage them within seconds, miss none of them,
and never see one twice. Phones are hostile automation targets:
per-message automations silently drop events, public tunnels churn, and
consumer restarts must not replay history.

## The watermark rule

Every component in this toolkit is built on one rule: **a durable
watermark plus a monotonic source ID gives exactly-once delivery across
arbitrary restarts.**

- The ingest server assigns each stored message an autoincrement `id`;
  consumers poll `GET /messages?since_id=N` and persist the largest `id`
  processed.
- The Mac relay uses the Messages database's own `ROWID` the same way:
  extraction is always `ROWID > watermark`, the watermark lives in
  `state.json`, and it advances only after the batch is appended and
  fsynced.
- The BlueBubbles client keeps a `dateCreated` cursor for REST polling
  and a GUID set for socket events.

Because the source (the phone's forwarded copy, or `chat.db` on the Mac)
is itself the buffer, any gap — sleep, network drop, reboot — is healed
by resuming from the watermark and backfilling in order. Backfilled rows
are distinguishable from live ones by their latency delta in the logs.

## Why three feeds

**Shortcut relay** is the zero-infrastructure path: the phone POSTs each
message through a public HTTPS tunnel to a local ingest server. Its
failure points are the phone automation (which can drop events silently)
and the tunnel (a public ingress guarded by a shared secret).

**Mac relay** removes both. A Mac already signed into Messages holds the
same conversations in `chat.db` — iMessage directly, SMS/RCS via the
phone's forwarding/iCloud sync. The watcher keeps *one* persistent SSH
connection open and runs the polling loop *on the Mac*, streaming new
rows back as JSON lines. That shape matters: a fresh SSH handshake
through a proxy can cost ~2 s, which makes per-query polling from the
consumer side too slow and too chatty; a Mac-local 1-second loop over an
already-open connection lands messages in ~1–2 s with no per-message
round trips. The remote loop snapshots `MAX(ROWID)` *before* selecting
the batch, so a message landing mid-iteration waits one tick instead of
being skipped. On disconnect the watcher reconnects with backoff
(2 s → 30 s cap), resumes from the watermark, and dedupes by ROWID.

**BlueBubbles feed** exists to *measure* the Mac relay: it consumes the
same conversations through the BlueBubbles server (Socket.IO, with a
REST-polling fallback if the socket never connects) and a scorer pairs
rows across feeds, reporting arrival deltas and anything one feed saw
that the other missed after a grace window. Both feeds pass through the
same enrichment module, so the comparison is apples-to-apples.

## Enrichment without guessing

Raw handles (phone numbers, email addresses) are unfriendly to read, so
records are enriched with contact names from a cache built out of the
Mac's AddressBook (`contacts_sync.py`): phones keyed by last 10 digits,
emails lowercased, refreshed at most hourly. Resolution is exact-match
or nothing — a handle that doesn't resolve stays a handle. The cache is
data, not code: it is gitignored and never leaves the machine.

## Sending, gated in code

Reading is only half a relay. `mac_send.py` sends through the Mac's
Messages app, and is built to be incapable of firing on its own:

1. The caller drafts recipient + body and obtains the owner's approval.
2. Only then is a one-time **nonce** file created containing the exact
   recipient and the SHA-256 of the exact body. The sender program has
   no code path that creates nonces.
3. A send requires both the `--approved` flag *and* a matching nonce
   ≤ 10 minutes old. Any byte of difference refuses the send. The nonce
   is consumed (deleted) *before* the send fires — one approval, one
   message; a failed send still burns the approval.
4. Success is reported only from evidence: the new `is_from_me` row with
   the exact body must appear in `chat.db` (polled up to 30 s). Exit
   codes are never trusted.

## Bank-alert decision engine

Bank alert texts arrive as separate messages, but transfers produce
*two* alerts (out of A, into B) that read as unrelated noise. The engine
in `server.py` keeps pairing state server-side so concurrent shortcut
runs can't race:

- Purchases send instantly.
- Non-purchase events look for a partner — same amount, opposite sign,
  different account, unpaired, within a pairing window — and collapse
  into one "transfer" line.
- A lone event is held briefly, then released as-is if no partner
  appears; a follow-up endpoint lets the phone shortcut ask for the
  release. Stale held events are flushed by later traffic so nothing is
  ever stranded.
- Duplicate wordings of the same event inside a short window are
  suppressed (purchases exempt — two identical real purchases both go
  out). Alerts from named external sources are complete on their own and
  never held. Unparseable alerts are forwarded raw rather than dropped.

## Watchdog

A watcher that dies silently is worse than none. `watchdog.py` runs
from a plain shell loop (no agent, no tokens burned while watching):

- Watcher process dead → restart it detached.
- Watcher alive but behind the database's `MAX(ROWID)` for more than
  ~6 minutes across consecutive checks → kill and restart.
- Mac unreachable → count consecutive failures; report `BROKEN` only at
  the threshold, once per incident (edge-triggered via a state file).

Status output is exactly one line — `OK`, `REPAIRED <detail>`, or
`BROKEN <detail>` — so a supervising agent or human reads the outcome,
not a log.

## Output discipline

Across all components, logs carry counts, IDs, and latency deltas only —
never message bodies. Bodies exist only in the feed data files
themselves.
