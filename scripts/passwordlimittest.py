#!/usr/bin/env python3
"""Wrong passwords for one account are limited, wherever they are tried.

Each password check is an argon2 verification. The interactive auth of /delete_devices,
/account/password and the like checked every password it was sent, as often as it was sent:
anyone with an access token could guess the account's password without end, and make the
server work for each guess (tracker #153). Now an account takes ten wrong passwords, then one
more every six seconds; a right one clears the count. Counted apart are those of who is signed in
(interactive auth), of who is not (/login, the OAuth sign-in page), and of the latter those from
an address that the account signed in from before (tracker #636). On a throwaway server:

  * alice's interactive auth refuses ten wrong passwords as wrong (401 M_FORBIDDEN);
  * the eleventh try, even with the right password, is refused as too many (M_LIMIT_EXCEEDED);
  * she still logs in, and so does bob;
  * after the wait, the right password passes, and clears the count: a wrong one after it is
    refused as wrong again;
  * forty wrong passwords for carol that come together are not all tried: ten are, the rest is too
    many;
  * eight sign-ins of dave at the same time with the right password all pass;
  * of fourteen wrong logins for erin from elsewhere ten are tried, the others get a 429 with
    `retry_after_ms`, and just so for a name that nobody has;
  * erin's interactive auth and her login from where she signed in before pass all the same; there
    she has ten tries too;
  * on the OAuth sign-in page, which never tells of a limit, frank signs in from where he did before
    whatever is tried from elsewhere, and is known at /login then as well; from another address
    the right password is refused as wrong after fourteen wrong ones. A name that nobody has is
    answered the same.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/passwordlimittest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, re, time, urllib.error, urllib.request

from concurrent.futures import ThreadPoolExecutor
from fedlab import SQL_TRUE, base, check, query, run_lab
from oauthtest import Browser


def main():
    run_lab(["mock"], run, federation_extra="disabled = true\n[oauth]\nenabled = true\n")


def run(hs, peers):
    hs.stop()
    hs.start(rate_limits="enabled = false\ntrust_x_forwarded_for = true")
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

    def login(user, password, client="192.0.2.1"):
        body = {"type": "m.login.password", "password": password, "identifier": {"type": "m.id.user", "user": user}}
        request = urllib.request.Request(hs.url + "/_matrix/client/v3/login", data=json.dumps(body).encode(), method="POST",
                                         headers={"Content-Type": "application/json", "X-Forwarded-For": client})
        try:
            with urllib.request.urlopen(request, timeout=30) as answer:
                return answer.status, json.load(answer)
        except urllib.error.HTTPError as e:
            return e.code, json.load(e)

    wrong = [delete_devices(f"guess{n}") for n in range(10)]
    check(all(st == 401 and r.get("errcode") == "M_FORBIDDEN" for st, r in wrong),
          f"ten wrong passwords are refused as wrong ({sorted({(st, r.get('errcode')) for st, r in wrong})})")
    st, r = delete_devices("pwpwpwpw")
    check(st == 401 and r.get("errcode") == "M_LIMIT_EXCEEDED",
          f"the eleventh, the right one, is refused as too many ({st} {r.get('errcode')} {r.get('error', '')})")
    st, r = login(alice, "pwpwpwpw")
    check(st == 200, f"which does not keep alice from logging in ({st} {r.get('errcode')})")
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

    erin, e = hs.register("erin")
    st, _ = login("erin", "pwpwpwpw", "192.0.2.5")
    assert st == 200, st

    def wrong_logins(user, client):
        with ThreadPoolExecutor(14) as pool:
            answers = list(pool.map(lambda n: login(user, f"guess{n}", client), range(14)))
        tried = [r for st, r in answers if (st, r["errcode"]) == (403, "M_FORBIDDEN")]
        waits = [r for st, r in answers if (st, r["errcode"]) == (429, "M_LIMIT_EXCEEDED") and 0 < r["retry_after_ms"] <= 6000]
        said = {r["error"] for r in tried}, {r["error"] for r in waits}
        return 10 <= len(tried) <= 11 and len(tried) + len(waits) == 14, said

    ok, hers = wrong_logins("erin", "203.0.113.9")
    check(ok, f"of fourteen wrong logins for erin ten are tried, the others are to wait ({hers})")
    ok, nobodys = wrong_logins("nobody", "203.0.113.9")
    check(ok and nobodys == hers, f"and so for a name that nobody has ({nobodys})")
    st, r = login("ERIN", "pwpwpwpw", "198.51.100.7")
    check(st == 429, f"also from another address, and with the name in capitals ({st} {r.get('errcode')})")
    check(together(erin, e, ["pwpwpwpw"]) == [200], "erin's interactive auth passes")
    st, r = login("erin", "pwpwpwpw", "192.0.2.5")
    check(st == 200, f"and she logs in from where she did before ({st} {r.get('errcode')})")
    ok, _ = wrong_logins("erin", "192.0.2.5")
    st, r = login("erin", "pwpwpwpw", "192.0.2.5")
    check(ok and st == 429, f"where wrong ones are counted too ({st} {r.get('errcode')})")

    on_the_oauth_page(hs, login, wrong_logins)


def on_the_oauth_page(hs, login, wrong_logins):
    st, meta = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    assert st == 200, meta

    def sign_in(user, password, client):
        """What the page says, without the name; None once signed in."""
        browser = Browser()
        browser.opener.addheaders.append(("X-Forwarded-For", client))
        _, url, page = browser.open(meta["account_management_uri"])
        target, hidden = Browser.form_with(page, url, 'name="username"')
        st, _, page = browser.open(target, {**hidden, "username": user, "password": password})
        if st == 200 and 'name="username"' not in page:
            return None
        return st, " ".join(re.sub(r"<[^>]*>", " ", page).replace(user, "NAME").split())

    def wrong_on_page(user, client):
        with ThreadPoolExecutor(14) as pool:
            return set(pool.map(lambda n: sign_in(user, f"guess{n}", client), range(14)))

    frank, _ = hs.register("frank")
    said = sign_in("frank", "pwpwpwpw", "192.0.2.6")
    check(said is None, f"frank signs in on the OAuth page ({said})")
    his = wrong_on_page("frank", "203.0.113.9")
    then = sign_in("frank", "pwpwpwpw", "198.51.100.7")
    check(len(his) == 1 and "Wrong username or password" in str(his) and his == {then},
          f"after many wrong ones the right one is refused as wrong from elsewhere ({his}, {then})")
    said = sign_in("frank", "pwpwpwpw", "192.0.2.6")
    check(said is None, f"while he signs in from where he did before ({said})")
    nobodys = wrong_on_page("nobody2", "203.0.113.9") | {sign_in("nobody2", "pwpwpwpw", "198.51.100.7")}
    check(nobodys == his, f"a name that nobody has is answered the same ({nobodys})")
    ok, _ = wrong_logins("frank", "203.0.113.9")
    st, r = login("frank", "pwpwpwpw", "192.0.2.6")
    check(ok and st == 200, f"the address of the page is known at /login ({st} {r.get('errcode')})")
    wrong_on_page("frank", "192.0.2.6")
    then = sign_in("frank", "pwpwpwpw", "192.0.2.6")
    check(his == {then}, f"where wrong ones are counted too ({then})")


if __name__ == "__main__":
    main()
