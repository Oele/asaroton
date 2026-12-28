#!/usr/bin/env python3
"""The large answers to joins share an amount of memory.

An answer is in memory until the room is stored, which can take a while when other servers have to
be asked. On a throwaway server, which has less of that memory than a real one, with mock servers:

  * a join whose answer does not fit beside those that are there is refused for now, and taken back
    at the server that accepted it; a join to a small room goes on meanwhile;
  * it succeeds when the other one is done;
  * a server that only announces a large answer takes nothing from the others.

Needs what scripts/fedlab.py needs. Runs on every storage (ASAROTON_LAB_BACKEND).

Usage: scripts/joinmemorytest.py
"""
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from failedjointest import Resident
from fedlab import check, run_lab, wait_for
from slowjointest import DeadServer, Room

# More than half of what a debug build has for all of them (`TOGETHER` in answers.rs).
LARGE = 20 * 1024 * 1024
# How long the keys of a silent server are waited for.
SILENCE = 12


class Large(Resident):
    """One whose answers are large, by something that nobody reads."""

    def send_join(self, handler, match, body):
        answer = handler.answer
        handler.answer = lambda status, content: answer(status, {**content, "org.example.padding": "x" * LARGE})
        super().send_join(handler, match, body)
        # The connection is used again.
        del handler.answer


class Announces(Resident):
    """One that says how large its answer is, and does not send it."""

    def __init__(self, *args):
        super().__init__(*args)
        self.asked, self.over = threading.Event(), threading.Event()

    def send_join(self, handler, _match, _body):
        handler.send_response(200)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(500 * 1024 * 1024))
        handler.end_headers()
        self.asked.set()
        self.over.wait(60)
        handler.close_connection = True


def run(hs, peers):
    first, second = peers["first"], peers["second"]
    _, a = hs.register("alice")
    bob, b = hs.register("bob")
    for peer in (first, second):
        peer.routes.append((re.compile(r"/_matrix/key/v2/query/"), lambda handler, _: handler.answer(200, {"server_keys": []})))

    def join(resident, token):
        started = time.monotonic()
        status, answer = hs.req("POST", f"/_matrix/client/v3/join/{quote(resident.room.id)}?server_name={quote(resident.peer.name)}", {}, token)
        return status, answer, time.monotonic() - started

    dead = DeadServer(SILENCE)
    waits = Large(first, Room(first, "waits", [dead]), "yes")
    other = Large(second, Room(second, "other"), "yes")
    small = Resident(second, Room(second, "small"), "yes")
    with ThreadPoolExecutor(2) as pool:
        print("-- while a large answer is in memory")
        hers = pool.submit(join, waits, a)
        assert wait_for(lambda: dead.asked, 30, 0.05)
        status, answer, seconds = join(other, b)
        check((status, answer.get("errcode")) == (429, "M_LIMIT_EXCEEDED"), f"another large one is refused for now ({status} {answer}, {seconds:.1f} s)")
        check(other.left() == [bob], f"and taken back where it was accepted ({other.left()})")
        status, answer, seconds = join(small, b)
        check(status == 200 and not hers.done(), f"a small room can be joined ({status} {answer}, {seconds:.1f} s)")
        status, answer, seconds = hers.result(timeout=90)
        check(status == 200, f"the first join succeeds ({status} {answer}, {seconds:.1f} s)")
        status, answer, seconds = join(other, b)
        check(status == 200, f"and then the other one does ({status} {answer}, {seconds:.1f} s)")

        print("-- while a large answer is announced")
        announced = Announces(first, Room(first, "announced"), "yes")
        hers = pool.submit(join, announced, a)
        assert announced.asked.wait(30)
        status, answer, seconds = join(Large(second, Room(second, "real"), "yes"), b)
        check(status == 200 and not hers.done(), f"one that comes is taken ({status} {answer}, {seconds:.1f} s)")
        announced.over.set()
        status, answer, _ = hers.result(timeout=90)
        check(status >= 500, f"the one that does not come fails ({status} {answer})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["first", "second"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
