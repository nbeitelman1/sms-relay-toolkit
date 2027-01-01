#!/usr/bin/env bash
# Hourly agent safety net: make sure the zero-token loop is alive, then
# run the watchdog once. Prints status lines for the calling agent:
# any line starting with BROKEN is the only thing worth messaging the owner.
set -u
cd "$(dirname "$0")"
alive=0
if [ -f watchdog-loop.pid ]; then
  kill -0 "$(cat watchdog-loop.pid)" 2>/dev/null && alive=1
fi
if [ "$alive" -eq 0 ]; then
  setsid nohup bash watchdog-loop.sh >/dev/null 2>&1 &
  echo "REPAIRED zero-token watchdog loop was down; restarted it."
fi
python3 watchdog.py
