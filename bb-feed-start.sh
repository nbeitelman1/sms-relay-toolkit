#!/bin/bash
# Start wrapper for the BlueBubbles feed client.
# Fetches the BlueBubbles server password from the Mac over SSH into the
# process environment at service start; the value is never written to a
# unit file, a log, or disk on this machine.
#
# Env:
#   MAC_RELAY_SSH_HOST   ssh alias for the Mac (default: macbook)
#   BB_PASSWORD_FILE     path of the password file ON the Mac
#                        (default: ~/bluebubbles/password.txt)
#   BB_URL               local forward to the BlueBubbles server
#                        (default: http://127.0.0.1:12341)
#   BB_PYTHON            python with python-socketio installed
#                        (default: python3)
set -u
cd "$(dirname "$0")"
HOST="${MAC_RELAY_SSH_HOST:-macbook}"
PW_FILE="${BB_PASSWORD_FILE:-~/bluebubbles/password.txt}"
PW=$(ssh -F "$HOME/.ssh/config" -o BatchMode=yes -o ConnectTimeout=30 "$HOST" "cat $PW_FILE" | tr -d '\r\n')
if [ -z "$PW" ]; then
  echo "bb-feed-start: password fetch from Mac failed" >&2
  sleep 5
  exit 1
fi
export BB_PASSWORD="$PW"
export BB_URL="${BB_URL:-http://127.0.0.1:12341}"
exec "${BB_PYTHON:-python3}" bb_feed_client.py
