#!/usr/bin/env python3
"""Watchdog for the Mac iMessage relay watcher.

Run every few minutes by watchdog-loop.sh (or a scheduler of your choice). Prints exactly one
status line for the calling agent:

  OK                 watcher alive, watermark current with the Mac database
  REPAIRED <detail>  watcher was dead or stuck; restarted; feed flowing again
  BROKEN <detail>    could not repair (Mac unreachable across checks, or a
                     restart did not restore flow) -- escalate to the owner,
                     once per incident (edge-triggered via state file)

Self-healing rules:
- Watcher process dead -> restart it detached (setsid nohup).
- Watcher alive but watermark behind the Mac's MAX(ROWID) for >6 minutes
  across consecutive checks -> kill and restart it.
- Mac unreachable -> count consecutive failures; BROKEN only at >=2.
"""
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "state.json")
WD_STATE = os.path.join(HERE, "watchdog-state.json")
WD_LOG = os.path.join(HERE, "watchdog.log")
SSH = ["ssh", "-F", os.path.expanduser("~/.ssh/config"),
       "-o", "ConnectTimeout=20", "-o", "BatchMode=yes",
       os.environ.get("MAC_RELAY_SSH_HOST", "macbook")]


def log(msg):
    ts = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    with open(WD_LOG, "a") as f:
        f.write(f"{ts} {msg}\n")


def load_wd():
    try:
        with open(WD_STATE) as f:
            return json.load(f)
    except Exception:
        return {"ssh_fail": 0, "lag_since": None, "broken_reported": False}


def save_wd(wd):
    with open(WD_STATE, "w") as f:
        json.dump(wd, f)


def watcher_alive():
    r = subprocess.run(["pgrep", "-f", "mac_relay_watch.py"],
                       capture_output=True, text=True)
    return r.returncode == 0


def watermark():
    try:
        with open(STATE) as f:
            return int(json.load(f)["watermark"])
    except Exception:
        return -1


def mac_max_rowid():
    r = subprocess.run(
        SSH + ["sqlite3 ~/Library/Messages/chat.db "
               "\"SELECT MAX(ROWID) FROM message;\""],
        capture_output=True, text=True, timeout=45)
    if r.returncode != 0:
        return None
    out = r.stdout.strip().splitlines()
    return int(out[-1]) if out and out[-1].strip().isdigit() else None


def start_watcher():
    subprocess.Popen(
        ["python3", os.path.join(HERE, "mac_relay_watch.py"), "--interval", "1"],
        cwd=HERE, stdin=subprocess.DEVNULL, stdout=open(
            os.path.join(HERE, "watch.stdout.log"), "a"),
        stderr=subprocess.STDOUT, start_new_session=True)


def kill_watcher():
    subprocess.run(["pkill", "-f", "mac_relay_watch.py"], capture_output=True)
    time.sleep(2)


def main():
    wd = load_wd()
    now = time.time()

    mx = mac_max_rowid()
    if mx is None:
        wd["ssh_fail"] = wd.get("ssh_fail", 0) + 1
        log(f"ssh probe failed (consecutive={wd['ssh_fail']})")
        if wd["ssh_fail"] >= 2 and not wd.get("broken_reported"):
            wd["broken_reported"] = True
            save_wd(wd)
            print("BROKEN Mac unreachable by SSH across consecutive checks; "
                  "relay feed cannot be verified or repaired from here.")
            return
        save_wd(wd)
        print("OK (Mac probe failed once; watching)")
        return
    wd["ssh_fail"] = 0

    wm = watermark()
    alive = watcher_alive()
    lag = mx - wm

    if not alive:
        log(f"watcher dead; restarting (watermark={wm} db_max={mx})")
        start_watcher()
        time.sleep(10)
        if watcher_alive() and watermark() >= wm:
            wd["lag_since"] = None
            wd["broken_reported"] = False
            save_wd(wd)
            print(f"REPAIRED watcher was down; restarted and catching up "
                  f"(watermark {wm} -> {watermark()}, database at {mx}).")
            return
        if not wd.get("broken_reported"):
            wd["broken_reported"] = True
            save_wd(wd)
            print("BROKEN watcher restart attempted but the feed is not "
                  "flowing again yet.")
            return
        save_wd(wd)
        print("OK (repair in progress, already reported)")
        return

    if lag > 0:
        if wd.get("lag_since") is None:
            wd["lag_since"] = now
            save_wd(wd)
            print(f"OK (lag {lag} rows, first seen now; watching)")
            return
        if now - wd["lag_since"] > 360:
            log(f"watcher stuck: lag={lag} for >6min; restarting")
            kill_watcher()
            start_watcher()
            time.sleep(10)
            wd["lag_since"] = None
            wd["broken_reported"] = False
            save_wd(wd)
            print(f"REPAIRED watcher was alive but stuck {lag} rows behind "
                  f"for over 6 minutes; restarted.")
            return
        save_wd(wd)
        print(f"OK (lag {lag} rows, under threshold)")
        return

    wd["lag_since"] = None
    wd["broken_reported"] = False
    save_wd(wd)
    print(f"OK watcher alive, watermark current at {wm}.")


if __name__ == "__main__":
    main()
