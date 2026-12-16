#!/usr/bin/env python3
"""A restart under systemd refuses no requests when the unit lets Asaroton keep its sockets.

The setting that removes the 502s of a deploy, tried on the real thing: a throwaway server run
as a transient systemd user service, once with `NotifyAccess=main`,
`FileDescriptorStoreMax=4` and `FileDescriptorStorePreserve=restart` (Asaroton then gives
systemd its listening sockets to keep, and takes them back after a restart), and once without
them, as the units ran before. While each is restarted, a request goes out every 50 ms:

  * without the settings, some of those requests are refused (the gap a deploy used to leave);
  * with them, none is: the server gave systemd both sockets, the next process says it serves
    on them, and every request during the restart is answered;
  * `systemctl stop` still stops it: the port is closed afterwards (so the watchdog's stop, or
    a stop by hand, is not undone by the next request).

Needs a systemd user instance (`systemctl --user`) and what scripts/fedlab.py needs. Takes
about half a minute.

Usage: scripts/fdstoretest.py [--keep]     (--keep leaves the work directory and database)
"""
import os, subprocess, threading, time, urllib.request
from concurrent.futures import ThreadPoolExecutor, wait
from http.client import HTTPException

from fedlab import BINARY, check, run_lab, wait_for

KEEP_SOCKETS = ["NotifyAccess=main", "FileDescriptorStoreMax=4", "FileDescriptorStorePreserve=restart"]


def main():
    run_lab(["unused"], run)


# The user manager is found through XDG_RUNTIME_DIR, which cron does not set.
ENV = {**os.environ, "XDG_RUNTIME_DIR": os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"}


def systemctl(*args):
    return subprocess.run(["systemctl", "--user", *args], capture_output=True, text=True, env=ENV)


def answered(url):
    try:
        with urllib.request.urlopen(url + "/_matrix/client/versions", timeout=30) as r:
            return r.status == 200
    except (OSError, HTTPException):
        return False


def restart_under_load(hs, unit):
    """Restarts the unit while asking every 50 ms; returns (answered, refused) counts."""
    restarting = threading.Event()
    sampled = threading.Event()

    def restart():
        time.sleep(0.3)
        restarting.set()
        try:
            done = systemctl("restart", unit)
        finally:
            restarting.clear()
        assert done.returncode == 0, done.stderr
        if not wait_for(lambda: answered(hs.url), 30, 0.2):
            raise AssertionError(f"{unit} did not become ready after restart")
        time.sleep(0.3)

    def probe():
        if restarting.is_set():
            sampled.set()
        return answered(hs.url)

    # Allow probes to block on the preserved socket during the one-second startup delay.
    # Queuing them until the server is back would hide the gap being tested.
    probes = []
    max_pending = 64
    with ThreadPoolExecutor(max_pending + 1) as pool:
        task = pool.submit(restart)
        while not task.done():
            assert sum(not p.done() for p in probes) < max_pending, "restart probes could not keep up"
            probes.append(pool.submit(probe))
            wait([task], timeout=0.05)
        task.result()
        results = [p.result() for p in probes]
    assert sampled.is_set(), "no requests started during the restart"
    return results.count(True), results.count(False)


def run_unit(hs, unit, properties):
    """Starts the lab server's configuration as a transient user service."""
    # A second before each start, so that a restart leaves a gap of at least that long, as
    # the start of a production server (its migrations, its SFU) does.
    command = ["systemd-run", "--user", f"--unit={unit}", "--collect", "-p", "Restart=no", "-p", "ExecStartPre=/bin/sleep 1",
               "-p", f"StandardOutput=append:{hs.log}", "-p", f"StandardError=append:{hs.log}",
               "--setenv=NO_COLOR=1"]
    for p in properties:
        command += ["-p", p]
    command += [BINARY, "--config", os.path.join(hs.work, "asaroton.toml"), "serve"]
    done = subprocess.run(command, capture_output=True, text=True, env=ENV)
    assert done.returncode == 0, done.stderr
    if not wait_for(lambda: answered(hs.url), 30, 0.2):
        raise SystemExit(f"server did not start under systemd, see {hs.log}")


def run(hs, peers):
    hs.stop()  # from here on systemd runs it, with the configuration fedlab wrote
    unit = f"asaroton-fdstore-{os.getpid()}"
    try:
        # As the units ran before: the restart leaves a gap.
        run_unit(hs, unit, [])
        ok, refused = restart_under_load(hs, unit)
        check(refused > 0, f"without the settings, requests during a restart are refused ({refused} of {ok + refused})")
        stopped = systemctl("stop", unit)
        assert stopped.returncode == 0, stopped.stderr

        # With them.
        before = len(hs.log_lines("gave systemd the listening socket"))
        run_unit(hs, unit, KEEP_SOCKETS)
        gave = hs.log_lines("gave systemd the listening socket")[before:]
        check(len(gave) == 2 and any("name=client" in g for g in gave) and any("name=federation" in g for g in gave), f"the server gave systemd both listening sockets ({len(gave)})")
        listening = len(hs.log_lines("listening (http)"))
        ok, refused = restart_under_load(hs, unit)
        check(refused == 0 and ok > 10, f"with them, no request during the restart is refused ({refused} refused, {ok} answered)")
        after = hs.log_lines("listening (http)")[listening:]
        check(len(after) == 2 and all("socket from systemd" in line for line in after), f"the next process serves on the sockets systemd kept ({[line.split('how=')[-1].strip() for line in after]})")

        # A stop is a stop.
        stopped = systemctl("stop", unit)
        assert stopped.returncode == 0, stopped.stderr
        time.sleep(0.5)
        check(not answered(hs.url), "after systemctl stop the port is closed, so nothing starts it again")
    finally:
        systemctl("stop", unit)
        systemctl("reset-failed", unit)


if __name__ == "__main__":
    main()
