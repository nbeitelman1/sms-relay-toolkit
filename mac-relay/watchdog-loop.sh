#!/usr/bin/env bash
# Zero-token watchdog loop: runs watchdog.py every 5 minutes, forever.
# No agent involved. Repairs happen inside watchdog.py; every status line
# is appended to watchdog-loop.log. A flock keeps duplicate loops out,
# and the loop records its own pid in watchdog-loop.pid for liveness checks.
set -u
cd "$(dirname "$0")"
exec 9>watchdog-loop.lock
flock -n 9 || exit 0
echo $$ > watchdog-loop.pid
while true; do
  python3 contacts_sync.py >/dev/null 2>&1 || true
  line="$(python3 watchdog.py 2>&1 | tail -1)"
  printf '%s %s\n' "$(date '+%Y-%m-%dT%H:%M:%S%z')" "$line" >> watchdog-loop.log
  sleep 300
done
