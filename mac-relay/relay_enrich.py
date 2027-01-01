#!/usr/bin/env python3
"""Shared sender/chat enrichment for the Mac relay feed.

Used by both mac_relay_watch.py and mac_relay_poll.py so every record in
mac-inbox.jsonl carries the same identity fields:

  from_name   contact name for the sender, or None (exact match or nothing)
  chat_id     chat.db chat_identifier for the conversation
  chat_label  human label: the chat's display name if it has one; for a
              group, the participants' resolved names (raw handles where
              a participant doesn't resolve); for a 1:1, the other
              party's resolved name or the chat_identifier.

Resolution reads contacts-cache.json (built by contacts_sync.py) and
reloads it whenever its mtime changes: phones keyed by last-10-digits,
emails lowercased. A resolved name that equals the raw handle counts as
unresolved (the cache holds a few records whose "name" is just an
address). No guessing, ever.
"""

import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
CACHE_PATH = HERE / "contacts-cache.json"

_cache = {"mtime": None, "phones": {}, "emails": {}}


def _load_contacts() -> dict:
    try:
        mtime = CACHE_PATH.stat().st_mtime
    except OSError:
        return _cache
    if _cache["mtime"] != mtime:
        try:
            data = json.loads(CACHE_PATH.read_text())
            _cache["phones"] = data.get("phones", {})
            _cache["emails"] = data.get("emails", {})
            _cache["mtime"] = mtime
        except Exception:
            pass  # keep the last good cache; enrichment is best-effort
    return _cache


def resolve_name(handle):
    """Contact name for a raw handle (phone or email), or None."""
    if not handle:
        return None
    cache = _load_contacts()
    name = None
    if "@" in handle:
        name = cache["emails"].get(handle.lower())
    if name is None:
        digits = "".join(ch for ch in handle if ch.isdigit())
        if digits:
            name = cache["phones"].get(digits[-10:])
    if name is None or name == handle:
        return None
    return name


def enrich(sender, is_from_me, chat_identifier, chat_name, participants_raw):
    """Build the {from_name, chat_id, chat_label} fields for one record."""
    from_name = None if is_from_me else resolve_name(sender)
    participants = [p.strip() for p in (participants_raw or "").split(",")
                    if p.strip()]
    if chat_name:
        chat_label = chat_name
    elif len(participants) > 1:
        chat_label = ", ".join(resolve_name(p) or p for p in participants)
    elif participants:
        chat_label = resolve_name(participants[0]) or chat_identifier
    elif not is_from_me:
        chat_label = resolve_name(sender) or chat_identifier
    else:
        chat_label = chat_identifier
    return {"from_name": from_name, "chat_id": chat_identifier,
            "chat_label": chat_label}
