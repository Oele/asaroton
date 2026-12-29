#!/usr/bin/env python3
"""`asaroton show-key` only looks: it names the key that the server signs with, and changes nothing.

  * while the server runs, it prints the key that the server publishes;
  * a database without tables gets none, and a file that is not there is not made;
  * a database with the tables of another version stays that, and the message says what to do;
  * where there is no key yet, none is made.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/showkeytest.py [--keep]
"""
import json, os, re, subprocess, urllib.request

import fedlab
from convertdbtest import Storage
from fedlab import BACKEND, BINARY, DATABASE, PGOPTIONS, check, query, run_lab

HISTORY = "asaroton_mysql_migrations" if BACKEND == "mysql" else "_sqlx_migrations"


def run(hs, peers):
    def show_key(database=None):
        path = os.path.join(hs.work, "show-key.toml")
        with open(os.path.join(hs.work, "asaroton.toml")) as f:
            text = f.read()
        if database:
            text = re.sub(r"(?m)^database_url = .*$", lambda _: f"database_url = {json.dumps(database)}", text)
        with open(path, "w") as f:
            f.write(text)
        done = subprocess.run([BINARY, "--config", path, "show-key"], timeout=60, text=True, capture_output=True,
                              env={**os.environ, "NO_COLOR": "1", "PGOPTIONS": PGOPTIONS})
        return done.returncode, done.stdout + done.stderr

    def versions():
        return [row[0] for row in query(f"SELECT version FROM {HISTORY} ORDER BY version")]

    with urllib.request.urlopen(hs.fed + "/_matrix/key/v2/server", timeout=10) as answer:
        published = {name: key["key"] for name, key in json.load(answer)["verify_keys"].items()}
    status, said = show_key()
    check(status == 0 and said.splitlines()[-1].split() == list(*published.items()),
          f"beside a running server it prints the key that is published ({said.strip()[-200:]})")

    empty = Storage(BACKEND, hs.work, f"{DATABASE}_empty")
    try:
        status, said = show_key(empty.url)
        if BACKEND == "sqlite":
            check(status != 0 and "there is no database" in said and not empty.file.exists(), f"a file that is not there is not made ({said.strip()[-200:]})")
        else:
            tables = (f"SELECT count(*) FROM information_schema.tables WHERE table_schema = '{empty.name}'" if BACKEND == "mysql"
                      else "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            made = (empty.mysql.sql(tables) if BACKEND == "mysql" else
                    subprocess.run(["psql", "-qXAt", empty.url, "-c", tables], check=True, capture_output=True, text=True).stdout).strip()
            check(status != 0 and "not an Asaroton database" in said and made == "0", f"a database without tables gets none ({made}: {said.strip()[-200:]})")
    finally:
        empty.drop()

    hs.stop()
    before = versions()
    query(f"CREATE TABLE newest AS SELECT * FROM {HISTORY} WHERE version = {before[-1]}")
    query(f"DELETE FROM {HISTORY} WHERE version = {before[-1]}")
    status, said = show_key()
    check(status != 0 and "run `migrate` on it" in said and versions() == before[:-1],
          f"a database of another version stays that ({versions()[-1]} of {before[-1]}: {said.strip()[-200:]})")
    query(f"INSERT INTO {HISTORY} SELECT * FROM newest WHERE version NOT IN (SELECT version FROM {HISTORY})")
    query("DROP TABLE newest")

    query("DELETE FROM server_signing_keys")
    status, said = show_key()
    keys = query("SELECT count(*) FROM server_signing_keys")[0][0]
    check(status != 0 and "no signing key yet" in said and keys == "0", f"without a key none is made ({keys}: {said.strip()[-200:]})")
    hs.start()
    check(show_key()[0] == 0, "and there is one when the server has started")


if __name__ == "__main__":
    run_lab([], run)
