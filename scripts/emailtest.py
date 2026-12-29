#!/usr/bin/env python3
"""Email addresses on accounts (`[email]`), verified by this server without an identity server.

A code goes to the address (`requestToken`); it comes back through the client (`submit_url`) or
through the link in the mail; the confirmed address goes on the account with the user's
password (`/account/3pid/add`), shows in `/account/3pid` and comes off again
(`/account/3pid/delete`). An address belongs to one account; repeated requests are idempotent
by `send_attempt`; wrong codes run out; a deactivated account frees its addresses; a
`next_link` over 2048 bytes is refused (tracker #146).

An address is the same in whatever case. Where two accounts have one, each in another case, from
before that was so, each signs in with its own, and nobody with a third (tracker #755).

A mailbox gets one mail a minute, whoever asks for it, and takes twenty wrong codes over all
sessions together; after that a session takes one, so that the right code still works at once.
Codes that are given back count apart from logins and registrations (tracker #630).

The lab sends its mail into a directory (`transport = "directory"`); the test reads the codes
from there.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/emailtest.py [--keep]
"""
import email, glob, json, os, re, tempfile, urllib.error, urllib.parse, urllib.request

from fedlab import BACKEND, base, changed, check, run_lab

MAILDIR = tempfile.mkdtemp(prefix="emailtest-mail-")
SUBMIT = "/_matrix/client/unstable/add_threepid/email/submit_token"


def mails():
    out = []
    for path in sorted(glob.glob(os.path.join(MAILDIR, "*.eml"))):
        with open(path, "rb") as f:
            msg = email.message_from_binary_file(f)
        body = msg.get_payload(decode=True).decode()
        code = re.search(r"The code is: (\d{6})", body)
        link = re.search(r"(https?://\S+submit_token\S+)", body)
        out.append({"to": msg["To"], "subject": msg["Subject"], "code": code and code.group(1), "link": link and link.group(1)})
    return out


def run(hs, peers):
    alice, a_token = hs.register("alice")
    bob, b_token = hs.register("bob")

    st, caps = hs.req("GET", "/_matrix/client/v3/capabilities", None, a_token)
    check(caps.get("capabilities", {}).get("m.3pid_changes", {}).get("enabled") is True, "m.3pid_changes is on with mail set up")

    def request(token, address, secret, attempt):
        return hs.req("POST", "/_matrix/client/v3/account/3pid/email/requestToken",
                      {"client_secret": secret, "email": address, "send_attempt": attempt}, token)

    def add(token, sid, secret):
        st, r = hs.req("POST", "/_matrix/client/v3/account/3pid/add", {"sid": sid, "client_secret": secret}, token)
        if st != 401 or "session" not in r:
            return st, r
        user = "alice" if token == a_token else "bob"
        return hs.req("POST", "/_matrix/client/v3/account/3pid/add",
                      {"sid": sid, "client_secret": secret, "auth": {"type": "m.login.password", "session": r["session"],
                       "identifier": {"type": "m.id.user", "user": user}, "password": "pwpwpwpw"}}, token)

    def submit(sid, secret, token):
        return hs.req("POST", SUBMIT, {"sid": sid, "client_secret": secret, "token": token})

    # A code by mail, idempotent by send_attempt, not twice a minute.
    st, r = request(a_token, " Ann@Example.ORG ", "secret-a1", 1)
    sid = r.get("sid")
    check(st == 200 and sid and r.get("submit_url", "").endswith(SUBMIT), f"requestToken answers with a sid and the submit_url ({st}, {r.get('submit_url')})")
    sent = mails()
    check(len(sent) == 1 and sent[0]["to"] == "ann@example.org" and sent[0]["code"] and sent[0]["code"] in sent[0]["subject"],
          f"one mail went to the address, lower-cased, with a six-digit code ({[m['to'] for m in sent]})")
    st, r = request(a_token, "ann@example.org", "secret-a1", 1)
    check(st == 200 and r.get("sid") == sid and len(mails()) == 1, f"the same send_attempt again: same sid, no second mail ({st})")
    st, r = request(a_token, "ann@example.org", "secret-a1", 2)
    check(st == 429 and r.get("errcode") == "M_LIMIT_EXCEEDED", f"a new send_attempt within a minute is held back ({st}, {r.get('errcode')})")
    # A browser on another origin can read when to try again (tracker #95).
    req = urllib.request.Request(hs.url + "/_matrix/client/v3/account/3pid/email/requestToken", method="POST",
                                 data=json.dumps({"client_secret": "secret-a1", "email": "ann@example.org", "send_attempt": 3}).encode(),
                                 headers={"Content-Type": "application/json", "Authorization": f"Bearer {a_token}", "Origin": "https://web.example"})
    try:
        urllib.request.urlopen(req, timeout=10)
        headers = {}
    except urllib.error.HTTPError as e:
        headers = {k.lower(): v for k, v in e.headers.items()}
    check(headers.get("retry-after", "").isdigit() and "retry-after" in headers.get("access-control-expose-headers", "").lower(),
          f"the 429 has Retry-After and exposes it to other origins ({headers.get('retry-after')}, {headers.get('access-control-expose-headers')})")

    # Not before the code is back; a wrong code is refused; the right one works.
    st, r = add(a_token, sid, "secret-a1")
    check(st == 400 and r.get("errcode") == "M_THREEPID_AUTH_FAILED", f"adding before the code is back is refused ({st}, {r.get('errcode')})")
    wrong = "000000" if sent[0]["code"] != "000000" else "111111"
    st, r = submit(sid, "secret-a1", wrong)
    check(st == 400 and r.get("errcode") == "M_THREEPID_AUTH_FAILED", f"a wrong code is refused ({st}, {r.get('errcode')})")
    st, r = submit(sid, "other-secret", sent[0]["code"])
    check(st == 400, f"the right code with another client secret is refused ({st})")
    st, r = submit(sid, "secret-a1", sent[0]["code"])
    check(st == 200 and r.get("success") is True, f"the right code confirms the address ({st}, {r})")
    st, r = add(a_token, sid, "secret-a1")
    check(st == 200, f"with her password Alice adds it to her account ({st}, {r.get('errcode')})")
    st, r = hs.req("GET", "/_matrix/client/v3/account/3pid", None, a_token)
    tp = r.get("threepids", [])
    check(st == 200 and [(t["medium"], t["address"]) for t in tp] == [("email", "ann@example.org")] and tp[0]["validated_at"] > 0,
          f"/account/3pid lists it ({tp})")
    st, signed_in = hs.req("POST", "/_matrix/client/v3/login", {
        "type": "m.login.password", "password": "pwpwpwpw",
        "identifier": {"type": "m.id.thirdparty", "medium": "email", "address": "ann@EXAMPLE.ORG"},
    })
    check(st == 200 and signed_in.get("user_id") == alice, "classic email sign-in works with only mail configured")

    # One mail a minute to a mailbox. The server keeps that in memory: a new one has not counted yet.
    def restart(**config):
        hs.stop()
        hs.start(**config)

    before = len(mails())
    st, r = request(b_token, "ANN@example.org", "secret-b1", 1)
    check(st == 429 and 0 < r.get("retry_after_ms", 0) <= 60_000 and len(mails()) == before,
          f"somebody else who asks for the same address waits for the minute as well ({st}, {r})")
    restart()

    # One account per address.
    st, r = request(b_token, "ANN@example.org", "secret-b1", 1)
    st2, r2 = request(b_token, "nobody@example.org", "secret-b0", 1)
    check(st == st2 == 200 and r.keys() == r2.keys() and len(r["sid"]) == len(r2["sid"]),
          f"another account that asks for it is answered as for an address of nobody's ({st}, {sorted(r)}; {st2}, {sorted(r2)})")
    told, other = ([m for m in mails() if m["to"] == to][-1] for to in ("ann@example.org", "nobody@example.org"))
    check(told["code"] is None and told["link"] is None and "already on an account" in told["subject"] and other["code"],
          f"only the mail says that it is on an account, without a code ({told['subject']})")
    st, r = add(b_token, r["sid"], "secret-b1")
    check(st == 400 and r.get("errcode") == "M_THREEPID_AUTH_FAILED", f"and it cannot be added ({st}, {r.get('errcode')})")

    # The link in the mail leads to a page that confirms it as well, once its button is pressed.
    st, r = request(b_token, "bob@example.org", "secret-b2", 1)
    bob_mail = [m for m in mails() if m["to"] == "bob@example.org"][-1]
    parts = urllib.parse.urlsplit(bob_mail["link"])

    class Stay(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *_):
            return None

    def page(query, pressed=None):
        """A browser opens the link, or sends the form on its page: the status, the page and where it leads."""
        try:
            resp = urllib.request.build_opener(Stay).open(hs.url + parts.path + "?" + query, pressed, timeout=30)
        except urllib.error.HTTPError as e:
            resp = e
        return resp.status, resp.read().decode(), resp.headers.get("location")

    sid2 = r.get("sid")
    opened = [page(parts.query) for _ in range(2)]
    st, r = add(b_token, sid2, "secret-b2")
    check(all(st == 200 and re.search(r'<form method="post"><button name="confirm" value="yes">', text) and "<script" not in text for st, text, _ in opened)
          and (st, r.get("errcode")) == (400, "M_THREEPID_AUTH_FAILED"), f"opening the link shows a page with a button and confirms nothing yet ({st}, {r}; {opened[0][1][-300:]})")
    st, text, _ = page(re.sub(r"token=\d+", "token=none", parts.query), b"confirm=yes")
    check(st == 400 and "not confirmed" in text, f"the button with a wrong code says so ({st}, {text[-120:]})")
    st, text, _ = page(parts.query, b"confirm=yes")
    check(st == 200 and "is confirmed" in text, f"the button confirms the address ({st}, {text[-120:]})")
    st, r = add(b_token, sid2, "secret-b2")
    check(st == 200, f"and Bob adds it ({st})")

    # Both have the same address, each in another case, as could be before.
    def sign_in(address):
        st, r = hs.req("POST", "/_matrix/client/v3/login", {
            "type": "m.login.password", "password": "pwpwpwpw",
            "identifier": {"type": "m.id.thirdparty", "medium": "email", "address": address}})
        return r.get("user_id") or (st, r.get("errcode"))

    def search(address):
        return hs.req("GET", "/_synapse/admin/v1/threepid/email/users/" + address, None, a_token)

    refused = (403, "M_FORBIDDEN")
    check(sign_in("ANN@Example.org") == alice, "an address signs in in another case")
    assert changed(f"UPDATE {base('users')} SET is_admin = TRUE WHERE user_id = '{alice}'") == 1
    st, r = search("ANN@example.org")
    check((st, r) == (200, {"user_id": alice}), f"and an administrator finds the account with it ({st}, {r})")
    st, r = search("nobody@example.org")
    check(st == 404, f"but none with an address of nobody's ({st})")
    whose, row = ("user_pk", "id") if BACKEND == "mysql" else ("user_id", "user_id")
    assert changed(f"INSERT INTO {base('user_threepids')} ({whose}, medium, address, validated_at, added_at) "
                   f"SELECT {row}, 'email', 'Ann@example.org', 1, 1 FROM {base('users')} WHERE user_id = '{bob}'") == 1
    who = [sign_in(address) for address in ("ann@example.org", "Ann@example.org", "ANN@example.org")]
    check(who == [alice, bob, refused], f"on two accounts each has its own spelling, and nobody a third ({who})")
    both = [{"address": "Ann@example.org", "user_id": bob}, {"address": "ann@example.org", "user_id": alice}]
    found = [search(address) for address in ("ann@example.org", "Ann@example.org", "ANN@example.org")]
    check([st for st, _ in found] == [200] * 3 and [r.get("user_id") for _, r in found] == [alice, bob, None]
          and all(sorted(r["accounts"], key=lambda one: one["address"]) == both for _, r in found),
          f"an administrator sees both ({found})")
    restart()
    said = hs.log_lines("email addresses are on more than one account")
    check(len(said) == 1 and "addresses=1" in said[0] and "example.org" not in said[0], f"the log has how many there are at the start ({said})")
    st, r = hs.req("POST", "/_matrix/client/v3/account/3pid/delete", {"medium": "email", "address": "Ann@example.org"}, b_token)
    who = [sign_in(address) for address in ("ann@example.org", "Ann@example.org", "ANN@example.org")]
    check(who == [alice] * 3, f"once one of them has it off, it is the other's in every case ({who})")

    # Wrong codes run out.
    st, r = request(b_token, "spare@example.org", "secret-b3", 1)
    sid3 = r.get("sid")
    code3 = [m for m in mails() if m["to"] == "spare@example.org"][-1]["code"]
    bad = "000000" if code3 != "000000" else "111111"
    for _ in range(5):
        submit(sid3, "secret-b3", bad)
    st, r = submit(sid3, "secret-b3", code3)
    check(st == 400, f"after five wrong codes even the right one is refused ({st})")

    # Also over all sessions of an address: more of them, which would take minutes to ask for.
    columns = "medium, address, token_hash, send_attempt, next_link, created_ts, last_sent_ts, expires_ts, validated_at, purpose"
    for n in range(4, 9):
        assert changed(f"INSERT INTO threepid_sessions (sid, client_secret, failures, {columns}) "
                       f"SELECT 'spare-{n}', 'secret-b{n}0', 0, {columns} FROM threepid_sessions WHERE sid = '{sid3}'") == 1
    st, r = submit("spare-4", "secret-b40", code3)
    check(st == 200, f"another session for that address takes the right one ({st})")
    for n in range(5, 8):
        got = [submit(f"spare-{n}", f"secret-b{n}0", bad)[0] for _ in range(4 if n == 7 else 5)]
    st, r = submit("spare-7", "secret-b70", code3)
    check(got == [400] * 4 and st == 200, f"nineteen wrong ones for an address are as good as none ({st}, {r})")
    submit("spare-8", "secret-b80", bad)
    st, r = submit("spare-8", "secret-b80", code3)
    check(st == 400 and "Too many" in r.get("error", ""), f"but after twenty a session takes one ({st}, {r})")
    assert changed("UPDATE threepid_sessions SET failures = 0 WHERE sid = 'spare-8'") == 1
    st, r = submit("spare-8", "secret-b80", code3)
    check(st == 200, f"so the right one still works at the first try ({st}, {r})")
    restart()

    # Off again, and freed by deactivation.
    st, r = hs.req("POST", "/_matrix/client/v3/account/3pid/delete", {"medium": "email", "address": "Ann@Example.org"}, a_token)
    check(st == 200 and r.get("id_server_unbind_result") == "no-support", f"Alice takes her address off ({st}, {r})")
    st, r = hs.req("GET", "/_matrix/client/v3/account/3pid", None, a_token)
    check(r.get("threepids") == [], "and the list is empty")
    st, r = request(b_token, "ann@example.org", "secret-b4", 1)
    check(st == 200, f"so another account may now ask for it ({st})")
    st, r = hs.req("POST", "/_matrix/client/v3/account/deactivate", {}, b_token)
    st, r = hs.req("POST", "/_matrix/client/v3/account/deactivate",
                   {"auth": {"type": "m.login.password", "session": r.get("session"),
                             "identifier": {"type": "m.id.user", "user": "bob"}, "password": "pwpwpwpw"}}, b_token)
    check(st == 200 and r.get("id_server_unbind_result") == "success",
          f"deactivation answers success: no address is bound to an identity server ({st}, {r})")
    st, r = request(a_token, "bob@example.org", "secret-a2", 1)
    check(st == 200, f"a deactivated account frees its addresses ({st}, {r.get('errcode')})")

    # next_link is kept with the session, and anyone can ask: no longer than a link (tracker #146).
    def with_link(secret, link):
        return hs.req("POST", "/_matrix/client/v3/account/3pid/email/requestToken",
                      {"client_secret": secret, "email": "next@example.org", "send_attempt": 1, "next_link": link})
    before = len(mails())
    long_link = "https://app.example/" + "x" * (2049 - len("https://app.example/"))
    st, r = with_link("secret-n1", long_link)
    check(st == 400 and r.get("errcode") == "M_INVALID_PARAM" and len(mails()) == before,
          f"a next_link of 2049 bytes is refused, without a mail ({st}, {r.get('errcode')})")
    next_link = long_link[:2048]
    st, r = with_link("secret-n2", next_link)
    check(st == 200 and len(mails()) == before + 1, f"one of 2048 bytes is taken ({st}, {r.get('errcode')})")
    st, _, to = page(urllib.parse.urlsplit(mails()[-1]["link"]).query, b"confirm=yes")
    check((st, to) == (303, next_link), f"and the button leads on to it ({st}, {str(to)[:60]})")

    restart(rate_limits="enabled = true\n[rate_limiting.logins]\nper_second = 0.01\nburst = 3\n"
                        "[rate_limiting.registrations]\nper_second = 0.01\nburst = 2")
    st, r = request(a_token, "last@example.org", "secret-a3", 1)
    code = mails()[-1]["code"]
    tries = [submit(r["sid"], "secret-a3", "none")[0] for _ in range(2)] + [submit(r["sid"], "secret-a3", code)[0]]
    check(tries == [400, 400, 200], f"codes are given back ({tries})")
    st, r = submit(r["sid"], "secret-a3", code)
    check(st == 429 and r.get("errcode") == "M_LIMIT_EXCEEDED", f"as often as one can log in ({st}, {r.get('errcode')})")
    st, _ = request(a_token, "later@example.org", "secret-a4", 1)
    st2, _ = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "password": "pwpwpwpw", "identifier": {"type": "m.id.user", "user": alice}})
    check(st == st2 == 200, f"which leaves the logins and the requests for a mail as they were ({st}, {st2})")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f"""
[email]
enabled = true
from = "Lab homeserver <matrix@sender.test>"
transport = "directory"
directory = "{MAILDIR}"
""")
