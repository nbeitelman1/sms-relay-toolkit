#!/usr/bin/env python3
"""Sync the Mac's AddressBook into a local sender-resolution cache.

Queries every AddressBook database on the Mac (the top-level
AddressBook-v22.abcddb plus each per-source DB under Sources/) over the
existing tailnet SSH path and builds contacts-cache.json:

  {"phones": {"5550100123": "Example Contact", ...},
   "emails": {"person@example.com": "Example Person", ...},
   "built_epoch": ..., "records": N}

Keys are normalized: phones to their last 10 digits (formatting and
country code stripped), emails lowercased. Resolution rule for the
watcher: exact key match or no name -- never a guess.

Refresh policy: if the cache is younger than MAX_AGE_S and --force is
not given, exit 0 without touching SSH (the watchdog loop calls this
every cycle; the SSH pull happens at most hourly).
"""
import glob
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CACHE = os.path.join(HERE, "contacts-cache.json")
MAX_AGE_S = 55 * 60
SSH = ["ssh", "-F", os.path.expanduser("~/.ssh/config"),
       "-o", "ConnectTimeout=20", "-o", "BatchMode=yes",
       os.environ.get("MAC_RELAY_SSH_HOST", "macbook")]

REMOTE = r"""
for DB in "$HOME/Library/Application Support/AddressBook/AddressBook-v22.abcddb" \
          "$HOME"/Library/Application\ Support/AddressBook/Sources/*/AddressBook-v22.abcddb; do
  [ -f "$DB" ] || continue
  sqlite3 "$DB" <<'SQL'
.mode list
.separator |
SELECT COALESCE(NULLIF(TRIM(COALESCE(ZFIRSTNAME,'') || ' ' || COALESCE(ZLASTNAME,'')), ''), COALESCE(ZORGANIZATION, '')) AS nm, 'P', p.ZFULLNUMBER
FROM ZABCDRECORD r JOIN ZABCDPHONENUMBER p ON p.ZOWNER = r.Z_PK
WHERE p.ZFULLNUMBER IS NOT NULL AND p.ZFULLNUMBER != '';
SELECT COALESCE(NULLIF(TRIM(COALESCE(ZFIRSTNAME,'') || ' ' || COALESCE(ZLASTNAME,'')), ''), COALESCE(ZORGANIZATION, '')) AS nm, 'E', e.ZADDRESS
FROM ZABCDRECORD r JOIN ZABCDEMAILADDRESS e ON e.ZOWNER = r.Z_PK
WHERE e.ZADDRESS IS NOT NULL AND e.ZADDRESS != '';
SQL
done
"""


def digits(s: str) -> str:
    return "".join(ch for ch in s if ch.isdigit())


def main() -> int:
    force = "--force" in sys.argv
    if not force and os.path.exists(CACHE):
        if time.time() - os.path.getmtime(CACHE) < MAX_AGE_S:
            return 0
    r = subprocess.run(SSH + ["sh", "-s"], input=REMOTE, capture_output=True,
                       text=True, timeout=120)
    if r.returncode != 0:
        print(f"contacts_sync: ssh/sqlite failed rc={r.returncode}: "
              f"{r.stderr.strip()[:200]}", file=sys.stderr)
        return 1
    phones, emails = {}, {}
    for line in r.stdout.splitlines():
        parts = line.split("|")
        if len(parts) != 3:
            continue
        name, kind, value = parts[0].strip(), parts[1], parts[2].strip()
        if not name or not value:
            continue
        if kind == "P":
            d = digits(value)
            if len(d) >= 10:
                phones.setdefault(d[-10:], name)
        elif kind == "E":
            emails.setdefault(value.lower(), name)
    if not phones and not emails:
        print("contacts_sync: no rows parsed; cache NOT overwritten",
              file=sys.stderr)
        return 1
    payload = {"phones": phones, "emails": emails,
               "built_epoch": int(time.time()),
               "records": len(set(phones.values()) | set(emails.values()))}
    tmp = CACHE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(payload, f)
    os.replace(tmp, CACHE)
    print(f"contacts_sync: {len(phones)} phones, {len(emails)} emails, "
          f"{payload['records']} named contacts")
    return 0


if __name__ == "__main__":
    sys.exit(main())
