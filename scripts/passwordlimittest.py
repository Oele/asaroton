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
    answered the same;
  * so it is with rate limits on, and on the page with grace's email address too. The page and
    /login with the address take ten wrong ones together and then one every six seconds, /login with
    her name as many again, however many addresses they come from. The page still takes ten
    sign-ins at once from one address.

Needs what scripts/fedlab.py needs. Takes about forty seconds.

Usage: scripts/passwordlimittest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, math, os, re, time, urllib.error, urllib.request

from concurrent.futures import ThreadPoolExecutor
from fedlab import BACKEND, SQL_TRUE, base, check, query, run_lab
from oauthtest import Browser

OAUTH = "disabled = true\n[oauth]\nenabled = true\n"


def main():
    run_lab(["mock"], run, federation_extra=OAUTH)


def most(begun):
    """How many wrong ones may have been tried since: ten, and one more for every six seconds."""
    return 10 + math.ceil((time.monotonic() - begun) / 6)


def then(wrong, right, refused):
    """What `wrong` says, and `right` after it, which is to be refused. A busy machine may take so long
    that one more could be tried by then. That one clears the count, and they are asked anew. Both
    are given which time it is."""
    for n in range(5):
        begun = time.monotonic()
        before, after = wrong(n), right(n)
        if refused(after) or time.monotonic() - begun < 6:
            break
    return before, after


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
        identifier = ({"type": "m.id.thirdparty", "medium": "email", "address": user} if "@" in user[1:]
                      else {"type": "m.id.user", "user": user})
        body = {"type": "m.login.password", "password": password, "identifier": identifier}
        request = urllib.request.Request(hs.url + "/_matrix/client/v3/login", data=json.dumps(body).encode(), method="POST",
                                         headers={"Content-Type": "application/json", "X-Forwarded-For": client})
        try:
            with urllib.request.urlopen(request, timeout=30) as answer:
                return answer.status, json.load(answer)
        except urllib.error.HTTPError as e:
            return e.code, json.load(e)

    wrong, (st, r) = then(lambda _: [delete_devices(f"guess{n}") for n in range(10)], lambda _: delete_devices("pwpwpwpw"),
                          lambda answer: answer[0] == 401)
    check(all(st == 401 and r.get("errcode") == "M_FORBIDDEN" for st, r in wrong),
          f"ten wrong passwords are refused as wrong ({sorted({(st, r.get('errcode')) for st, r in wrong})})")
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

    begun = time.monotonic()
    answers = together(carol, c, [f"guess{n}" for n in range(40)])
    tried = answers.count("M_FORBIDDEN")
    check(10 <= tried <= most(begun) and tried + answers.count("M_LIMIT_EXCEEDED") == 40, f"of forty wrong ones at once ten are tried ({tried})")
    answers = together(dave, d, ["pwpwpwpw"] * 8)
    check(answers == [200] * 8, f"eight right ones at once all pass ({answers})")

    erin, e = hs.register("erin")
    st, _ = login("erin", "pwpwpwpw", "192.0.2.5")
    assert st == 200, st

    def wrong_logins(user, client):
        begun = time.monotonic()
        with ThreadPoolExecutor(14) as pool:
            answers = list(pool.map(lambda n: login(user, f"guess{n}", client), range(14)))
        tried = [r for st, r in answers if (st, r["errcode"]) == (403, "M_FORBIDDEN")]
        waits = [r for st, r in answers if (st, r["errcode"]) == (429, "M_LIMIT_EXCEEDED") and 0 < r["retry_after_ms"] <= 6000]
        said = {r["error"] for r in tried}, {r["error"] for r in waits}
        return 10 <= len(tried) <= most(begun) and len(tried) + len(waits) == 14, said

    def told(answer):
        return answer[0] == 429

    # The address is another each time, since she is known where she signed in.
    (ok, hers), (st, r) = then(lambda _: wrong_logins("erin", "203.0.113.9"),
                               lambda n: login("ERIN", "pwpwpwpw", f"198.51.100.{7 + n}"), told)
    check(ok, f"of fourteen wrong logins for erin ten are tried, the others are to wait ({hers})")
    check(st == 429, f"also from another address, and with the name in capitals ({st} {r.get('errcode')})")
    ok, nobodys = wrong_logins("nobody", "203.0.113.9")
    check(ok and nobodys == hers, f"and so for a name that nobody has ({nobodys})")
    check(together(erin, e, ["pwpwpwpw"]) == [200], "erin's interactive auth passes")
    st, r = login("erin", "pwpwpwpw", "192.0.2.5")
    check(st == 200, f"and she logs in from where she did before ({st} {r.get('errcode')})")
    (ok, _), (st, r) = then(lambda _: wrong_logins("erin", "192.0.2.5"), lambda _: login("erin", "pwpwpwpw", "192.0.2.5"), told)
    check(ok and st == 429, f"where wrong ones are counted too ({st} {r.get('errcode')})")

    on_the_oauth_page(hs, login, wrong_logins)
    with_rate_limits(hs, login)


def page_sign_in(hs):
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

    return sign_in


def on_the_oauth_page(hs, login, wrong_logins):
    sign_in = page_sign_in(hs)

    def wrong_on_page(user, client):
        with ThreadPoolExecutor(14) as pool:
            return set(pool.map(lambda n: sign_in(user, f"guess{n}", client), range(14)))

    frank, _ = hs.register("frank")
    said = sign_in("frank", "pwpwpwpw", "192.0.2.6")
    check(said is None, f"frank signs in on the OAuth page ({said})")
    his, last = then(lambda _: wrong_on_page("frank", "203.0.113.9"),
                     lambda n: sign_in("frank", "pwpwpwpw", f"198.51.100.{7 + n}"), bool)
    check(len(his) == 1 and "Wrong username or password" in str(his) and his == {last},
          f"after many wrong ones the right one is refused as wrong from elsewhere ({his}, {last})")
    said = sign_in("frank", "pwpwpwpw", "192.0.2.6")
    check(said is None, f"while he signs in from where he did before ({said})")
    nobodys = wrong_on_page("nobody2", "203.0.113.9") | {sign_in("nobody2", "pwpwpwpw", "198.51.100.7")}
    check(nobodys == his, f"a name that nobody has is answered the same ({nobodys})")
    ok, _ = wrong_logins("frank", "203.0.113.9")
    st, r = login("frank", "pwpwpwpw", "192.0.2.6")
    check(ok and st == 200, f"the address of the page is known at /login ({st} {r.get('errcode')})")
    _, last = then(lambda _: wrong_on_page("frank", "192.0.2.6"), lambda _: sign_in("frank", "pwpwpwpw", "192.0.2.6"), bool)
    check(his == {last}, f"where wrong ones are counted too ({last})")


def with_rate_limits(hs, login):
    """Here the OAuth pages have limits of their own as well."""
    grace, _ = hs.register("grace")
    address = "grace@example.org"
    user = (("user_pk", f"(SELECT id FROM {base('users')} WHERE user_id = '{grace}')") if BACKEND == "mysql"
            else ("user_id", f"'{grace}'"))
    query(f"INSERT INTO {base('user_threepids')} ({user[0]}, medium, address, validated_at, added_at)"
          f" VALUES ({user[1]}, 'email', '{address}', 0, 0)")
    mail = os.path.join(hs.work, "mail")
    os.makedirs(mail)
    hs.stop()
    hs.start(OAUTH + '[email]\nenabled = true\nfrom = "Lab <matrix@sender.test>"\ntransport = "directory"\n'
             f"directory = {json.dumps(mail)}\n", rate_limits="enabled = true\ntrust_x_forwarded_for = true")
    sign_in = page_sign_in(hs)
    said = sign_in("grace", "pwpwpwpw", "192.0.2.8")
    check(said is None, f"with rate limits on, grace signs in on the page ({said})")

    # Each from an address of its own, so that no limit per address is met.
    ways = [(sign_in, "grace"), (sign_in, address), (login, address), (login, "grace"), (sign_in, "nobody3")]
    tries = [(way, n) for n in range(12) for way in range(len(ways))]

    def attempt(tried):
        way, n = tried
        ask, name = ways[way]
        return way, ask(name, f"guess{n}", f"203.0.{way}.{n + 1}")

    begun = time.monotonic()
    with ThreadPoolExecutor(len(tries)) as pool:
        answers = list(pool.map(attempt, tries))
    at_most = most(begun)
    by_name, by_address, api_address, api_name, nobodys = (
        [answer for way, answer in answers if way == wanted] for wanted in range(len(ways)))
    check(len(set(by_name)) == 1 and set(by_name) == set(nobodys) and "Wrong username or password" in str(by_name[0]),
          f"every wrong one on the page is refused as wrong, as for a name that nobody has ({set(by_name)}, {set(nobodys)})")
    check(len(set(by_address)) == 1 and "Wrong username or password" in str(by_address[0]),
          f"with her email address too ({set(by_address)})")
    check(all((st, r["errcode"]) == (403, "M_FORBIDDEN") for st, r in api_address), "and so is /login with it")
    # What is not tried says so only in the log.
    left_out = [line for line in hs.log_lines("too many wrong passwords were tried for this account") if grace in line]
    tried = len(by_name + by_address + api_address) - len(left_out)
    check(10 <= tried <= at_most, f"of those {len(by_name + by_address + api_address)} no more than {at_most} are tried ({tried})")
    tried = [st for st, _ in api_name].count(403)
    check(10 <= tried <= at_most and tried + [st for st, _ in api_name].count(429) == len(api_name),
          f"and as many again of /login with her name ({tried})")
    for name in ("grace", address):
        said = sign_in(name, "pwpwpwpw", "192.0.2.8")
        check(said is None, f"grace signs in on the page from where she did before, as {name} ({said})")

    begun = time.monotonic()
    with ThreadPoolExecutor(14) as pool:
        answers = list(pool.map(lambda n: sign_in("nobody3", f"guess{n}", "198.51.100.9"), range(14)))
    at_most = most(begun)
    tried = [answer for answer in answers if answer == nobodys[0]]
    waits = [answer for answer in answers if answer[0] == 429 and "Too many attempts" in answer[1]]
    check(10 <= len(tried) <= at_most and len(tried) + len(waits) == 14,
          f"the page takes ten sign-ins at once from one address ({len(tried)}, {len(waits)})")


if __name__ == "__main__":
    main()
