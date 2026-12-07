#!/usr/bin/env python3
"""Save a standalone pre-upgrade snapshot of an Asaroton SQLite database.

Stop the homeserver first to include every write up to the upgrade. The online
backup API includes committed WAL data even if it has not been checkpointed.
"""

import argparse
import os
from pathlib import Path
import sqlite3
import tempfile
import time
from contextlib import closing


def snapshot(source, destination):
    busy_since = None

    def watch_lock(status, remaining, total):
        nonlocal busy_since
        if status in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            now = time.monotonic()
            if busy_since is None:
                busy_since = now
            elif now - busy_since >= 30:
                raise TimeoutError("database was locked for 30 seconds")
        else:
            busy_since = None

    with tempfile.TemporaryDirectory(dir=destination.parent, prefix=".sqlite-backup-") as work:
        archive = Path(work) / "snapshot.sqlite"
        archive.touch(mode=0o600)
        source_uri = source.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(source_uri, uri=True)) as src:
            with closing(sqlite3.connect(archive)) as dst:
                src.backup(dst, pages=256, progress=watch_lock)
                # The archive must be readable by itself, even from a read-only backup volume.
                dst.execute("PRAGMA journal_mode=DELETE").fetchone()

        uri = archive.resolve().as_uri() + "?mode=ro&immutable=1"
        with closing(sqlite3.connect(uri, uri=True)) as saved:
            result = saved.execute("PRAGMA integrity_check").fetchone()[0]
            if result != "ok":
                raise ValueError(f"backup integrity check failed: {result}")
            row = saved.execute(
                "SELECT version FROM _sqlx_migrations WHERE success ORDER BY version DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise ValueError("archive contains no applied Asaroton migrations")
            saved.execute("SELECT event_id FROM events LIMIT 0")

        with archive.open("rb") as stream:
            os.fsync(stream.fileno())
        # A concurrent retry must never overwrite a recovery point.
        os.link(archive, destination)
        directory = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return row[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="existing Asaroton SQLite database")
    parser.add_argument("destination", type=Path, help="new snapshot filename")
    args = parser.parse_args()
    try:
        version = snapshot(args.source, args.destination)
    except (OSError, sqlite3.Error, ValueError) as error:
        parser.exit(1, f"sqlite-backup: {error}\n")
    print(f"Saved schema {version} to {args.destination}")


if __name__ == "__main__":
    main()
