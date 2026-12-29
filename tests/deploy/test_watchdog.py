"""What the watchdog stops Asaroton for, and what not: it runs for a few looks with commands of ours."""
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "deploy/systemd/asaroton-watchdog.sh"


def executable(path, commands):
    path.write_text("#!/bin/sh\n" + commands + "\n")
    path.chmod(0o700)


class Watchdog(unittest.TestCase):
    def look(self, *, sent=(0,), servers=1, queued="0 0", pid=None, until=None, **settings):
        """The watchdog's own log, once it holds `until` or after some looks, and whether it stopped the unit.
        `sent`: how many deliveries the database has counted at each look, and at all after the last of them."""
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "sent").write_text("".join(f"{count}\n" for count in sent))
            (root / "log").touch()
            tools = root / "bin"
            tools.mkdir()
            executable(tools / "systemctl", f'''case "$1" in
  stop) touch {root}/stopped ;;
  is-active) echo look >> {root}/looks; [ ! -e {root}/stopped ] ;;
  show) echo {pid or os.getpid()} ;;
esac''')
            executable(tools / "journalctl", f"touch {root}/log-asked")
            # The number of the look is that of the line, and the last one stays.
            executable(tools / "runuser", f'''n=$(wc -l < {root}/looks)
count=$(head -n "$n" {root}/sent | tail -n 1)
[ -z "$count" ] || echo "$count {servers} {queued}"''')
            executable(tools / "logger", ":")
            environment = {"PATH": f"{tools}:/usr/bin:/bin", "WATCHDOG_LOG": str(root / "log"), "WATCHDOG_INTERVAL": "0.1",
                           "WATCHDOG_MAIL_TO": "", "DISK_PATH": work, "MIN_FREE_GB": "0", "LC_ALL": "C.UTF-8"}
            environment.update({name: str(value) for name, value in settings.items()})
            errors = root / "errors"
            with errors.open("w") as out:
                process = subprocess.Popen(["/bin/sh", str(SCRIPT)], env=environment, stderr=out)
            try:
                end = time.monotonic() + 60
                while time.monotonic() < end:
                    looks = (root / "looks").read_text().count("look") if (root / "looks").exists() else 0
                    log = (root / "log").read_text()
                    if (until in log) if until else looks > 3:
                        break
                    time.sleep(0.05)
            finally:
                process.terminate()
                process.wait()
            self.assertEqual("", errors.read_text())
            self.assertFalse((root / "log-asked").exists())
            return (root / "log").read_text(), (root / "stopped").exists()

    def test_one_message_to_thousands_of_servers_is_no_flood(self):
        log, stopped = self.look(sent=(500_000, 506_000, 512_000), servers=6000, queued="24000 4")
        self.assertFalse(stopped, log)

    def test_much_talk_is_no_flood(self):
        log, stopped = self.look(sent=(0, 2000, 4000), servers=200)
        self.assertFalse(stopped, log)

    def test_servers_that_are_away_are_no_flood(self):
        log, stopped = self.look(queued="9000 18")
        self.assertFalse(stopped, log)

    def test_a_loop_is_stopped(self):
        # Above what a signed number of 32 bits holds.
        start = 5_000_000_000
        log, stopped = self.look(sent=(start, start + 7000, start + 15000), servers=200, until="STOPPED")
        self.assertTrue(stopped, log)
        self.assertRegex(log, "(7000|8000|15000) federation transactions in the last minute, to 200 servers")

    def test_a_loop_to_one_server_is_stopped(self):
        log, stopped = self.look(sent=(0, 400, 800, 1200), servers=3, until="STOPPED")
        self.assertTrue(stopped, log)
        self.assertIn("1200 federation transactions in the last minute, to 3 servers", log)

    def test_what_was_sent_before_does_not_count(self):
        log, stopped = self.look(sent=(9_000_000,), servers=40)
        self.assertFalse(stopped, log)

    def test_a_count_that_starts_again_is_no_flood(self):
        log, stopped = self.look(sent=(9_000_000, 0, 100, 150), servers=1)
        self.assertFalse(stopped, log)

    def test_rows_that_change_without_a_delivery_are_no_flood(self):
        log, stopped = self.look(sent=(0, 20_000), servers=0)
        self.assertFalse(stopped, log)

    def test_a_database_that_does_not_answer_stops_nothing(self):
        log, stopped = self.look(sent=("", "", 7_000_000, ""), servers=3)
        self.assertFalse(stopped, log)

    def test_a_queue_that_grows_for_all_is_stopped(self):
        log, stopped = self.look(queued="30000 150", until="STOPPED")
        self.assertTrue(stopped, log)
        self.assertIn("30000 rows queued in federation_outbox, 150 or more for half of the servers", log)

    def test_a_busy_processor_is_only_told(self):
        busy = subprocess.Popen([sys.executable, "-c", "while True: pass"])
        try:
            log, stopped = self.look(pid=busy.pid, until="BUSY", WATCHDOG_INTERVAL=1, MAX_CPU=5, CPU_LOOKS=2)
        finally:
            busy.kill()
            busy.wait()
        self.assertIn("used more than 5% of a processor for 2 seconds", log)
        self.assertFalse(stopped, log)
        self.assertEqual(1, log.count("BUSY"))


if __name__ == "__main__":
    unittest.main()
