"""What the watchdog stops Asaroton for, and what not: it runs for a few looks with commands of ours."""
import os
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "deploy/systemd/asaroton-watchdog.sh"


def executable(path, commands):
    path.write_text("#!/bin/sh\n" + commands + "\n")
    path.chmod(0o700)


def sent(server, *, events=0, edus=1, ago=5, form="text"):
    at = (datetime.now(timezone.utc) - timedelta(seconds=ago)).strftime("%Y-%m-%dT%H:%M:%S.123456Z")
    if form == "json":
        return (f'{{"timestamp":"{at}","level":"DEBUG","fields":{{"message":"transaction sent",'
                f'"destination":"{server}","pdu_count":{events},"edu_count":{edus}}}}}')
    if form == "colours":
        def field(name, value):
            return f"\033[3m{name}\033[0m\033[2m=\033[0m{value}"
        return (f"\033[2m{at}\033[0m \033[34mDEBUG\033[0m sender: transaction sent {field('destination', server)} "
                f"{field('pdu_count', events)} {field('edu_count', edus)}")
    return f"{at} DEBUG sender: transaction sent destination={server} pdu_count={events} edu_count={edus}"


class Watchdog(unittest.TestCase):
    def look(self, *, lines=(), queued="0 0", pid=None, until=None, **settings):
        """The watchdog's own log, once it holds `until` or after some looks, and whether it stopped the unit."""
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "journal").write_text("".join(line + "\n" for line in lines))
            (root / "log").touch()
            tools = root / "bin"
            tools.mkdir()
            executable(tools / "systemctl", f'''case "$1" in
  stop) touch {root}/stopped ;;
  is-active) echo look >> {root}/looks; [ ! -e {root}/stopped ] ;;
  show) echo {pid or os.getpid()} ;;
esac''')
            executable(tools / "journalctl", f"cat {root}/journal")
            executable(tools / "runuser", f"echo '{queued}'")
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
            return (root / "log").read_text(), (root / "stopped").exists()

    def test_one_message_to_thousands_of_servers_is_no_flood(self):
        lines = [sent(f"s{n}.test", events=1, edus=2) for n in range(6000)]
        log, stopped = self.look(lines=lines, queued="24000 4")
        self.assertFalse(stopped, log)

    def test_servers_that_are_away_are_no_flood(self):
        log, stopped = self.look(queued="9000 18")
        self.assertFalse(stopped, log)

    def test_a_loop_is_stopped(self):
        for form in ("text", "colours", "json"):
            with self.subTest(form=form):
                lines = [sent(f"s{n % 40}.test", form=form, edus=3) for n in range(1200)]
                log, stopped = self.look(lines=lines, until="STOPPED")
                self.assertTrue(stopped, log)
                self.assertIn("1200 federation transactions in the last minute, up to 30 to one server, "
                              "with 90 events and EDUs for the average one", log)

    def test_a_loop_to_one_server_is_stopped(self):
        lines = [sent("one.test") for _ in range(400)] + [sent(f"s{n}.test") for n in range(700)]
        log, stopped = self.look(lines=lines, until="STOPPED")
        self.assertTrue(stopped, log)
        self.assertIn("up to 400 to one server", log)

    def test_what_the_log_was_late_with_does_not_count(self):
        log, stopped = self.look(lines=[sent("one.test", ago=300) for _ in range(2000)])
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
