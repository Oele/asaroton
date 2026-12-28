#!/usr/bin/env python3
"""A database is used by one server only: the one whose accounts are in it.

On a throwaway server, stopped each time, and then started with another `server_name` on the same
database:

  * as long as there are no accounts any name will do: a mistake at the first start can be corrected;
  * with accounts, a name with one capital in it, or another one, is refused at the start. The
    message says which name the database has. `show-key` and `import-synapse` refuse as well;
  * the same without the note that the first start left, as in a database of an older version: the
    accounts tell, also when a bridge made the only one;
  * with the right name the server starts each time, and the upload is still there.

Needs what scripts/fedlab.py needs. Takes some ten seconds.

Usage: scripts/servernametest.py [--keep]
"""
import json, os, subprocess, tempfile, urllib.request

from fedlab import ADMIN_DB, BINARY, PGOPTIONS, SERVER_NAME, base, changed, check, query, run_lab

BRIDGE = {"id": "bridge", "url": None, "as_token": "as-token-of-the-bridge", "hs_token": "hs-token", "sender_localpart": "bridgebot",
          "rate_limited": False, "namespaces": {"users": [{"exclusive": True, "regex": "@bridged_.*"}], "aliases": [], "rooms": []}}
NOTE = f"FROM {base('server_settings')} WHERE name = 'server_name'"


def run(hs, peers):
    def config(name):
        """The configuration of the last start, with another name."""
        with open(os.path.join(hs.work, "asaroton.toml")) as f:
            text = f.read().replace(f'server_name = "{hs.name}"', f'server_name = "{name}"', 1)
        path = os.path.join(hs.work, "renamed.toml")
        with open(path, "w") as f:
            f.write(text)
        return path

    def refused(name, *command, belongs_to=SERVER_NAME):
        """Whether the program ends by itself, and says whose the database is."""
        try:
            done = subprocess.run([BINARY, "--config", config(name), *command], timeout=8, text=True, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, env={**os.environ, "NO_COLOR": "1", "PGOPTIONS": PGOPTIONS})
        except subprocess.TimeoutExpired:
            return False
        return done.returncode != 0 and f'belongs to the server "{belongs_to}"' in done.stdout

    def noted():
        return [row[0] for row in query(f"SELECT value {NOTE}")]

    def restart(name):
        hs.stop()
        hs.name = name
        hs.start()

    print("-- without accounts")
    check(noted() == [SERVER_NAME], f"the first start notes the name ({noted()})")
    for name in ("sneder.test", SERVER_NAME):
        restart(name)
        check(noted() == [name], f"without accounts another name is taken: {name} ({noted()})")

    print("-- with an account of a bridge")
    st, r = hs.req("POST", "/_matrix/client/v3/register", {"type": "m.login.application_service", "username": "bridged_ann", "inhibit_login": True}, BRIDGE["as_token"])
    assert st == 200, r
    hs.stop()
    changed(f"DELETE {NOTE}")
    check(refused("sneder.test") and noted() == [], "with one, another name is refused, though none was noted")
    hs.start()
    check(noted() == [SERVER_NAME], "and the right one is taken, and noted")

    print("-- with a user and an upload")
    _, token = hs.register("alice")

    def ask(method, path, data=None):
        r = urllib.request.Request(hs.url + path, data=data, method=method, headers={"Authorization": "Bearer " + token, "Content-Type": "text/plain"})
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.read()

    uri = json.loads(ask("POST", "/_matrix/media/v3/upload", b"an upload"))["content_uri"]
    hs.stop()
    capital = SERVER_NAME.capitalize()
    for what in ("noted", "not noted"):
        for name in (capital, "sneder.test", SERVER_NAME + ":8448"):
            check(refused(name), f"{name} is refused, with the right name {what}")
        check(refused(capital, "import-synapse", "--from", ADMIN_DB) if hs.sqlite_file is None and hs.mysql is None else True,
              f"import-synapse refuses it too, with the right name {what}")
        hs.start()
        check(noted() == [SERVER_NAME] and ask("GET", "/_matrix/client/v1/media/download/" + uri.removeprefix("mxc://")) == b"an upload",
              "the right name starts, and the upload is there")
        hs.stop()
        changed(f"DELETE {NOTE}")
    if hs.sqlite_file is None and hs.mysql is None:
        check(refused(capital, "show-key"), "show-key refuses it too")
    hs.start()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="fedlab-bridge-") as directory:
        with open(os.path.join(directory, "bridge.yaml"), "w") as f:
            json.dump(BRIDGE, f)
        run_lab([], run, federation_extra="disabled = true", extra_config=f'[appservices]\nregistration_dir = "{directory}"\n')
