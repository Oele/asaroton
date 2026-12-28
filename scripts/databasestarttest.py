#!/usr/bin/env python3
"""A server that starts before its database waits for it.

The server is given a database behind a unix socket that is not there yet, as at a boot of the
machine where both start at the same time. It does not end, says what it waits for, and answers once
the socket is there. PostgreSQL only: what waits is the same for MySQL, and SQLite is a file.

Needs what scripts/fedlab.py needs. Takes about five seconds.

Usage: scripts/databasestarttest.py [--keep]
"""
import os, socket, threading, time
from urllib.parse import quote, urlsplit

from fedlab import ADMIN_DB, BACKEND, DATABASE, check, run_lab

AWAY = 3


def relay(path, address):
    """Passes what comes to the socket at `path` on to the database at `address`."""
    def copy(source, target):
        try:
            while data := source.recv(65536):
                target.sendall(data)
        except OSError:
            pass
        for end in (source, target):
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    listener = socket.socket(socket.AF_UNIX)
    listener.bind(path)
    listener.listen()
    while True:
        client, _ = listener.accept()
        database = socket.create_connection(address)
        for ends in ((client, database), (database, client)):
            threading.Thread(target=copy, args=ends, daemon=True).start()


def run(hs, peers):
    if BACKEND != "postgres":
        print("PostgreSQL only")
        return
    hs.stop()
    real = urlsplit(ADMIN_DB)
    login = f"{real.username}:{real.password}@" if real.password else f"{real.username}@"
    sockets = os.path.join(hs.work, "sockets")
    os.mkdir(sockets)
    hs.storage_url = f"postgres://{login}{quote(sockets, safe='')}/{quote(DATABASE, safe='')}"

    def later():
        time.sleep(AWAY)
        relay(os.path.join(sockets, ".s.PGSQL.5432"), (real.hostname or "localhost", real.port or 5432))

    threading.Thread(target=later, daemon=True).start()
    hs.start()
    check(hs.start_seconds >= AWAY, f"the server started once its database was there ({hs.start_seconds:.1f} s)")
    check(hs.log_lines("the database cannot be reached"), "and said what it waited for")


if __name__ == "__main__":
    run_lab([], run)
