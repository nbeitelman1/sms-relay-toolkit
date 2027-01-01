#!/usr/bin/env python3
"""bb_feed_client.py — BlueBubbles parallel feed + relay scoreboard.

Connects to the BlueBubbles server on the Mac through the local SSH
forward (127.0.0.1:12341 -> Mac 127.0.0.1:1234) and appends every message
it sees to bluebubbles-feed.jsonl, in the same field shape as the Mac
relay's mac-inbox.jsonl, enriched by the SAME relay_enrich module the
relay uses (shared contacts cache) so the two feeds are directly
comparable. BlueBubbles' native chat object supplies the participant
list / display name fed into that enrichment whenever it is present.

Transport: Socket.IO (new-message / updated-message events) is primary.
If the socket never connects within SOCKET_GRACE seconds of startup,
the client falls back to REST polling of /api/v1/message/query every
2s with a dateCreated cursor, and stays on polling for the rest of the
run. The transport in use is recorded in bb-feed-status.json.

Scoreboard: a tailer watches mac-inbox.jsonl (read-only) and stamps the
wall-clock arrival of every new relay row; the scorer pairs rows seen
in both feeds into bb-vs-relay-score.jsonl (delta = bb - relay
arrival, seconds; negative = BlueBubbles faster), flags rows seen in
only one feed after a 10-minute grace, and maintains
bb-vs-relay-summary.md.

The server password comes from the BB_PASSWORD environment variable
(the start wrapper fetches it over SSH from the Mac at service start).
It is never logged. Log lines carry counts, ROWIDs and GUIDs only —
never message bodies.

State (offsets, pending pairs, counters) persists in
bb-score-state.json so a restart resumes scoring without duplicates.
"""

import json
import os
import sys
import threading
import time
import urllib.request
import urllib.error
from datetime import datetime
from pathlib import Path
from statistics import median
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
RELAY_DIR = HERE / "mac-relay"
BB_FEED_PATH = HERE / "bluebubbles-feed.jsonl"
SCORE_PATH = HERE / "bb-vs-relay-score.jsonl"
SUMMARY_PATH = HERE / "bb-vs-relay-summary.md"
STATE_PATH = HERE / "bb-score-state.json"
STATUS_PATH = HERE / "bb-feed-status.json"
RELAY_INBOX = RELAY_DIR / "mac-inbox.jsonl"

sys.path.insert(0, str(RELAY_DIR))
from relay_enrich import enrich  # noqa: E402  (read-only reuse)

ET = ZoneInfo(os.environ.get("RELAY_TZ", "UTC"))
BASE = os.environ.get("BB_URL", "http://127.0.0.1:12341")
PASSWORD = os.environ.get("BB_PASSWORD", "")
GRACE_SECONDS = 600
SOCKET_GRACE = 150
POLL_INTERVAL = 2.0

_lock = threading.Lock()
_stop = False

state = {
    "relay_offset": None,          # byte offset into mac-inbox.jsonl
    "bb_seen": {},                 # rowid -> {arrival, guid, has_name, label_source, msg_epoch}
    "relay_seen": {},              # rowid -> {arrival, msg_epoch}
    "resolved": {},                # rowid -> "both" | "missed:relay" | "missed:bluebubbles"
    "seen_guids": [],              # recent BB guids (dedupe), tail kept
    "deltas": [],                  # recent paired deltas, tail kept
    "counters": {
        "bb_records": 0, "relay_records": 0,
        "bb_nonme": 0, "bb_named": 0,
        "relay_nonme": 0, "relay_named": 0,
        "both": 0, "missed_relay": 0, "missed_bb": 0,
    },
    "transport": "socket.io (connecting)",
    "started_at": None,
    "last_bb_event_at": None,
    "poll_cursor_ms": None,
}


def log(msg: str) -> None:
    print(f"[{datetime.now(ET).isoformat(timespec='seconds')}] {msg}",
          flush=True)


def save_state() -> None:
    try:
        tmp = STATE_PATH.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(state))
        tmp.replace(STATE_PATH)
    except Exception as e:
        log(f"state save failed: {e}")


def load_state() -> None:
    global state
    if STATE_PATH.exists():
        try:
            state = json.loads(STATE_PATH.read_text())
            log("state loaded from disk")
        except Exception as e:
            log(f"state load failed ({e}); starting fresh")
    if state.get("started_at") is None:
        state["started_at"] = time.time()
    if state.get("relay_offset") is None:
        try:
            state["relay_offset"] = RELAY_INBOX.stat().st_size
        except OSError:
            state["relay_offset"] = 0
        log(f"relay tailer baselined at offset {state['relay_offset']}")


def write_status() -> None:
    try:
        STATUS_PATH.write_text(json.dumps({
            "transport": state["transport"],
            "started_at": state["started_at"],
            "last_bb_event_at": state["last_bb_event_at"],
            "counters": state["counters"],
            "updated_at": time.time(),
        }, indent=1))
    except Exception:
        pass


# ---------------------------------------------------------------- BB API

def api_post(path: str, body: dict, timeout: int = 15):
    req = urllib.request.Request(
        f"{BASE}{path}?password={PASSWORD}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def fetch_message_with_chats(guid: str):
    """Best-effort single-message fetch when a socket payload lacks chats."""
    try:
        req = urllib.request.Request(
            f"{BASE}/api/v1/message/{guid}?password={PASSWORD}"
            "&with=chats,handle")
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read()).get("data")
            return data if isinstance(data, dict) else None
    except Exception:
        return None


# ------------------------------------------------------------ BB records

def process_bb_message(msg: dict, arrival: float) -> None:
    if not isinstance(msg, dict):
        return
    guid = msg.get("guid")
    if not guid:
        return
    with _lock:
        if guid in state["seen_guids"]:
            return  # update to an already-recorded message; feed holds one row
    chats = msg.get("chats") or []
    if not chats:
        full = fetch_message_with_chats(guid)
        if full:
            msg = full
            chats = msg.get("chats") or []
    chat = chats[0] if chats else None
    label_source = "bb-native" if chat is not None else "enrich"
    handle = msg.get("handle") or {}
    is_me = bool(msg.get("isFromMe"))
    sender = "ME" if is_me else (handle.get("address") or "")
    service = handle.get("service")
    if not service and chat and chat.get("guid"):
        service = chat["guid"].split(";")[0]
    chat_identifier = chat.get("chatIdentifier") if chat else None
    chat_name = chat.get("displayName") if chat else None
    participants_raw = ""
    if chat:
        participants_raw = ",".join(
            p.get("address", "") for p in (chat.get("participants") or []))
    enr = enrich(sender, is_me, chat_identifier, chat_name, participants_raw)
    epoch = int((msg.get("dateCreated") or 0) // 1000)
    record = {
        "rowid": msg.get("originalROWID"),
        "epoch": epoch,
        "datetime_local": datetime.fromtimestamp(epoch, ET).isoformat(
            timespec="seconds") if epoch else None,
        "from": sender,
        "from_name": enr["from_name"],
        "service": service,
        "is_from_me": is_me,
        "text": msg.get("text"),
        "chat_id": enr["chat_id"],
        "chat_label": enr["chat_label"],
    }
    with _lock:
        if guid in state["seen_guids"]:
            return
        state["seen_guids"].append(guid)
        state["seen_guids"] = state["seen_guids"][-1000:]
        with BB_FEED_PATH.open("a") as f:
            f.write(json.dumps(record) + "\n")
            f.flush()
            os.fsync(f.fileno())
        c = state["counters"]
        c["bb_records"] += 1
        if not is_me:
            c["bb_nonme"] += 1
            if enr["from_name"]:
                c["bb_named"] += 1
        rowid = record["rowid"]
        if rowid is not None and str(rowid) not in state["resolved"]:
            state["bb_seen"][str(rowid)] = {
                "arrival": arrival, "guid": guid,
                "has_name": enr["from_name"] is not None,
                "label_source": label_source, "msg_epoch": epoch}
        state["last_bb_event_at"] = arrival
        save_state()
        write_status()
    log(f"bb record rowid={record['rowid']} guid={guid} "
        f"label_source={label_source}")


# ------------------------------------------------------------- transports

def run_socket() -> None:
    import socketio
    sio = socketio.Client(reconnection=True, reconnection_attempts=0,
                          reconnection_delay=2, reconnection_delay_max=30)

    @sio.on("new-message")
    def _new(data):
        process_bb_message(data, time.time())

    @sio.on("updated-message")
    def _upd(data):
        process_bb_message(data, time.time())

    @sio.on("connect")
    def _conn():
        with _lock:
            if state["transport"].startswith("socket.io"):
                state["transport"] = "socket.io"
                save_state()
                write_status()
        log("socket.io connected")

    @sio.on("disconnect")
    def _disc():
        log("socket.io disconnected (client will reconnect)")

    url = f"{BASE}?password={PASSWORD}"
    while not _stop:
        try:
            sio.connect(url, transports=["websocket", "polling"],
                        wait_timeout=20)
            sio.wait()
        except Exception as e:
            log(f"socket connect/wait error: {type(e).__name__}")
            time.sleep(5)
        if sio.connected:
            try:
                sio.disconnect()
            except Exception:
                pass


def run_polling() -> None:
    # Baseline the cursor at the newest existing message so the fallback
    # never replays history into the feed.
    with _lock:
        if state.get("poll_cursor_ms") is None:
            try:
                data = api_post("/api/v1/message/query",
                                {"limit": 1, "offset": 0, "sort": "DESC"})
                rows = data.get("data") or []
                state["poll_cursor_ms"] = rows[0]["dateCreated"] if rows else 0
            except Exception as e:
                log(f"poll cursor baseline failed: {type(e).__name__}")
                state["poll_cursor_ms"] = 0
            save_state()
    log(f"REST polling active, cursor={state['poll_cursor_ms']}")
    while not _stop:
        try:
            with _lock:
                cursor = state["poll_cursor_ms"]
            data = api_post("/api/v1/message/query", {
                "limit": 100, "offset": 0, "sort": "ASC", "after": cursor,
                "with": ["chats", "chats.participants", "handle"]})
            rows = data.get("data") or []
            now = time.time()
            for m in rows:
                process_bb_message(m, now)
                dc = m.get("dateCreated") or 0
                if dc > cursor:
                    cursor = dc
            with _lock:
                if cursor != state["poll_cursor_ms"]:
                    state["poll_cursor_ms"] = cursor
                    save_state()
        except Exception as e:
            log(f"poll error: {type(e).__name__}")
        time.sleep(POLL_INTERVAL)


def transport_supervisor(socket_thread) -> None:
    """After SOCKET_GRACE with no socket connection, fall back to polling."""
    deadline = time.time() + SOCKET_GRACE
    while not _stop and time.time() < deadline:
        if state["transport"] == "socket.io":
            return  # socket won; polling never starts
        time.sleep(2)
    if state["transport"] == "socket.io":
        return
    with _lock:
        state["transport"] = "rest-poll (socket.io fallback)"
        save_state()
        write_status()
    log("socket.io did not connect within grace; REST polling fallback engaged")
    run_polling()


# ------------------------------------------------------------ relay tail

def run_relay_tailer() -> None:
    while not _stop:
        try:
            size = RELAY_INBOX.stat().st_size
            with _lock:
                offset = state["relay_offset"]
            if size < offset:  # file replaced/truncated; resync to end
                offset = size
            if size > offset:
                with RELAY_INBOX.open("rb") as f:
                    f.seek(offset)
                    chunk = f.read(size - offset)
                text = chunk.decode("utf-8", errors="replace")
                lines = text.split("\n")
                consumed = 0
                now = time.time()
                changed = False
                for line in lines[:-1]:  # last element may be a partial line
                    consumed += len(line.encode()) + 1
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    rowid = rec.get("rowid")
                    if rowid is None:
                        continue
                    with _lock:
                        c = state["counters"]
                        c["relay_records"] += 1
                        if not rec.get("is_from_me"):
                            c["relay_nonme"] += 1
                            if rec.get("from_name"):
                                c["relay_named"] += 1
                        key = str(rowid)
                        if (key not in state["resolved"]
                                and key not in state["relay_seen"]):
                            state["relay_seen"][key] = {
                                "arrival": now,
                                "msg_epoch": rec.get("epoch")}
                        changed = True
                with _lock:
                    state["relay_offset"] = offset + consumed
                    if changed:
                        save_state()
                        write_status()
        except FileNotFoundError:
            pass
        except Exception as e:
            log(f"relay tail error: {type(e).__name__}: {e}")
        time.sleep(0.5)


# ---------------------------------------------------------------- scorer

def emit_score(line: dict) -> None:
    with SCORE_PATH.open("a") as f:
        f.write(json.dumps(line) + "\n")
        f.flush()
        os.fsync(f.fileno())


def write_summary() -> None:
    c = state["counters"]
    deltas = state["deltas"]
    med = median(deltas) if deltas else None
    pending = sum(1 for k in set(state["bb_seen"]) | set(state["relay_seen"])
                  if k not in state["resolved"])
    bb_rate = (100.0 * c["bb_named"] / c["bb_nonme"]) if c["bb_nonme"] else None
    rl_rate = (100.0 * c["relay_named"] / c["relay_nonme"]) if c["relay_nonme"] else None
    lines = [
        "# BlueBubbles vs Mac relay — scoreboard",
        "",
        f"Updated: {datetime.now(ET).isoformat(timespec='seconds')}",
        f"Transport in use: **{state['transport']}**",
        "",
        f"- Seen in both feeds: **{c['both']}**",
        f"- BlueBubbles only (relay missed): **{c['missed_relay']}**",
        f"- Relay only (BlueBubbles missed): **{c['missed_bb']}**",
        f"- Pending (inside 10-minute grace): {pending}",
        f"- Median arrival delta (BB − relay): "
        + (f"**{med:+.2f}s** (negative = BlueBubbles faster)"
           if med is not None else "no paired messages yet"),
        f"- Records written — BlueBubbles: {c['bb_records']}, "
        f"relay observed: {c['relay_records']}",
        "- Sender-name resolution (non-me messages): "
        + (f"BlueBubbles feed {bb_rate:.0f}% ({c['bb_named']}/{c['bb_nonme']}), "
           f"relay {rl_rate:.0f}% ({c['relay_named']}/{c['relay_nonme']})"
           if bb_rate is not None and rl_rate is not None
           else "no non-me messages scored yet"),
        "",
        "Method: relay arrival = wall-clock moment the scorer first saw the",
        "row appended to mac-inbox.jsonl (0.5s tail poll); BB arrival =",
        "wall-clock moment the event was processed. Both feeds enriched by",
        "the same relay_enrich module + contacts cache.",
    ]
    SUMMARY_PATH.write_text("\n".join(lines) + "\n")


def run_scorer() -> None:
    while not _stop:
        try:
            now = time.time()
            dirty = False
            with _lock:
                keys = set(state["bb_seen"]) | set(state["relay_seen"])
                for key in keys:
                    if key in state["resolved"]:
                        continue
                    bb = state["bb_seen"].get(key)
                    rl = state["relay_seen"].get(key)
                    if bb and rl:
                        delta = round(bb["arrival"] - rl["arrival"], 3)
                        emit_score({
                            "guid": bb["guid"], "rowid": int(key),
                            "relay_arrival_epoch": round(rl["arrival"], 3),
                            "bb_arrival_epoch": round(bb["arrival"], 3),
                            "delta_seconds": delta,
                            "has_name_in_bb_record": bb["has_name"],
                            "chat_label_source": bb["label_source"],
                            "resolved": "both"})
                        state["resolved"][key] = "both"
                        state["deltas"].append(delta)
                        state["deltas"] = state["deltas"][-500:]
                        state["counters"]["both"] += 1
                        dirty = True
                    elif bb and now - bb["arrival"] > GRACE_SECONDS:
                        emit_score({
                            "guid": bb["guid"], "rowid": int(key),
                            "missed_by": "relay",
                            "bb_arrival_epoch": round(bb["arrival"], 3),
                            "message_epoch": bb["msg_epoch"],
                            "has_name_in_bb_record": bb["has_name"],
                            "chat_label_source": bb["label_source"],
                            "resolved": "missed"})
                        state["resolved"][key] = "missed:relay"
                        state["counters"]["missed_relay"] += 1
                        dirty = True
                    elif rl and now - rl["arrival"] > GRACE_SECONDS:
                        emit_score({
                            "guid": None, "rowid": int(key),
                            "missed_by": "bluebubbles",
                            "relay_arrival_epoch": round(rl["arrival"], 3),
                            "message_epoch": rl["msg_epoch"],
                            "resolved": "missed"})
                        state["resolved"][key] = "missed:bluebubbles"
                        state["counters"]["missed_bb"] += 1
                        dirty = True
                # prune resolved pendings older than an hour
                for store in ("bb_seen", "relay_seen"):
                    for key in list(state[store]):
                        if key in state["resolved"]:
                            arr = state[store][key].get("arrival", now)
                            if now - arr > 3600:
                                del state[store][key]
                if len(state["resolved"]) > 5000:
                    state["resolved"] = dict(
                        list(state["resolved"].items())[-3000:])
                if dirty:
                    save_state()
                    write_status()
            write_summary()
        except Exception as e:
            log(f"scorer error: {type(e).__name__}: {e}")
        time.sleep(2)


def main() -> None:
    if not PASSWORD:
        log("BB_PASSWORD is empty; cannot authenticate. Exiting.")
        sys.exit(1)
    load_state()
    write_status()
    write_summary()
    log(f"bb feed client starting; base={BASE}; transport=pending")
    threads = [
        threading.Thread(target=run_socket, daemon=True, name="socket"),
        threading.Thread(target=run_relay_tailer, daemon=True, name="tail"),
        threading.Thread(target=run_scorer, daemon=True, name="scorer"),
    ]
    for t in threads:
        t.start()
    transport_supervisor(threads[0])
    # transport_supervisor returns only when the socket won; if polling
    # was engaged it runs until stop. Either way, park the main thread.
    while not _stop:
        time.sleep(5)


if __name__ == "__main__":
    main()
