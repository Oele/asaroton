#!/usr/bin/env python3
"""Wrong passwords for one account are limited, wherever they are tried.

Each password check is an argon2 verification. The interactive auth of /delete_devices,
/account/password and the like checked every password it was sent, as often as it was sent:
anyone with an access token could guess the account's password without end, and make the
server work for each guess (tracker #153). Now an account takes ten wrong passwords, then one
more every six seconds; a right one clears the count. On a throwaway server:

  * alice's interactive auth refuses ten wrong passwords as wrong (401 M_FORBIDDEN);
  * the eleventh try, even with the right password, is refused as too many (M_LIMIT_EXCEEDED);
  * so is /login for alice (429), while bob logs in;
  * after the wait, the right password passes, and clears the count: a wrong one after it is
    refused as wrong again;
  * forty wrong passwords for carol that come together are not all tried: ten are, the rest is too
    many;
  * eight sign-ins of dave at the same time with the right password all pass.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/passwordlimittest.py [--keep]     (--keep leaves the work directory and database)
"""
import time

from concurrent.futures import ThreadPoolExecutor
from fedlab import SQL_TRUE, base, check, query, run_lab


def main():
    run_lab(["mock"], run, federation_extra="disabled = true\n")


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, _ = hs.register("bob")
    # Synthetic Synapse-style bcrypt hash of the lab password, with a nonzero version.
    legacy_hash = "$2b$04$vfqZv2Cfibxc1XQyXGX6yemSqwF0oT6g2JmJwhEp/8Rv1Pr2.MWI6"
    query(f"UPDATE {base('users')} SET password_hash = '{legacy_hash}', credential_version = 17 WHERE user_id = '{bob}'")

    def delete_devices(password):
        st, r = hs.req("POST", "/_matrix/client/v3/delete_devices", {"devices": ["NOSUCHDEVICE"]}, a)
        assert st == 401, (st, r)
        auth = {"type": "m.login.password", "session": r["session"], "password": password,
                "identifier": {"type": "m.id.user", "user": alice}}
        return hs.req("POST", "/_matrix/client/v3/delete_devices", {"devices": ["NOSUCHDEVICE"], "auth": auth}, a)

    def login(user, password):
        return hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "password": password,
                                                           "identifier": {"type": "m.id.user", "user": user}})

    wrong = [delete_devices(f"guess{n}") for n in range(10)]
    check(all(st == 401 and r.get("errcode") == "M_FORBIDDEN" for st, r in wrong),
          f"ten wrong passwords are refused as wrong ({sorted({(st, r.get('errcode')) for st, r in wrong})})")
    st, r = delete_devices("pwpwpwpw")
    check(st == 401 and r.get("errcode") == "M_LIMIT_EXCEEDED",
          f"the eleventh, the right one, is refused as too many ({st} {r.get('errcode')} {r.get('error', '')})")
    st, r = login(alice, "pwpwpwpw")
    check(st == 429 and r.get("errcode") == "M_LIMIT_EXCEEDED" and r.get("retry_after_ms", 0) > 0,
          f"so is /login for alice ({st} {r.get('errcode')} retry_after_ms={r.get('retry_after_ms')})")
    st, r = login(bob.replace("@bob:", "@BOB:", 1), "pwpwpwpw")
    check(st == 200 and r.get("user_id") == bob and "access_token" in r,
          f"while bob logs in with an imported password and case-folded identifier ({st})")
    check(query(f"SELECT password_hash LIKE '$argon2id$%', credential_version FROM users WHERE user_id = '{bob}'")
          == [[SQL_TRUE, "17"]], "the bcrypt upgrade preserves the credential version used to issue the session")

    time.sleep(6.5)
    st, r = delete_devices("pwpwpwpw")
    check(st == 200, f"after the wait the right password passes ({st} {r.get('errcode')})")
    st, r = delete_devices("one more guess")
    check(st == 401 and r.get("errcode") == "M_FORBIDDEN", f"and cleared the count: a wrong one is wrong again ({st} {r.get('errcode')})")

    # Over the interactive auth, since /login has a limit per address as well.
    carol, c = hs.register("carol")
    dave, d = hs.register("dave")

    def together(user, token, passwords):
        def session(_):
            return hs.req("POST", "/_matrix/client/v3/delete_devices", {"devices": ["NOSUCHDEVICE"]}, token)[1]["session"]

        def attempt(tried):
            auth = {"type": "m.login.password", "session": tried[0], "password": tried[1],
                    "identifier": {"type": "m.id.user", "user": user}}
            st, r = hs.req("POST", "/_matrix/client/v3/delete_devices", {"devices": ["NOSUCHDEVICE"], "auth": auth}, token)
            return r.get("errcode") or st

        sessions = [session(p) for p in passwords]
        with ThreadPoolExecutor(len(passwords)) as pool:
            return list(pool.map(attempt, zip(sessions, passwords)))

    answers = together(carol, c, [f"guess{n}" for n in range(40)])
    tried = answers.count("M_FORBIDDEN")
    # One more may be tried for every six seconds that they take.
    check(10 <= tried <= 11 and tried + answers.count("M_LIMIT_EXCEEDED") == 40, f"of forty wrong ones at once ten are tried ({tried})")
    answers = together(dave, d, ["pwpwpwpw"] * 8)
    check(answers == [200] * 8, f"eight right ones at once all pass ({answers})")


if __name__ == "__main__":
    main()
