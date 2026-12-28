#!/usr/bin/env python3
"""Exercise mailbox-confirmed expiry extensions and restore pending links in an isolated database."""
import argparse
import concurrent.futures
import email
import re
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from fedlab import Homeserver
from roomadminfedtest import API, admin
from storage_upgrade_backends import storage_fixture


VALIDITY = "/_synapse/admin/v1/account_validity/validity"
CLIENT = API + "/account_validity"


def confirm(link, *, submit):
    data = b"confirm=yes" if submit else None
    try:
        with urllib.request.urlopen(urllib.request.Request(link, data=data), timeout=12) as result:
            return result.status, result.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def scenario(backend, binary, root):
    mail = root / "mail"
    mail.mkdir()
    delivery = f'\n[email]\nenabled = true\nfrom = "Account test <fixture@sender.test>"\ntransport = "directory"\ndirectory = "{mail}"\n'
    policy = '\n[account_validity]\nperiod_ms = 120000\nrenew_before_ms = 30000\nlink_lifetime_ms = '
    with storage_fixture(backend, root) as fixture:
        hs = Homeserver(str(root), [], server_name="renewal.test", extra_config=delivery)
        hs.storage_url = fixture.source_url
        try:
            hs.start(binary=binary)
            _, operator = admin(hs)
            user, member = hs.register("orchid")
            _, observer = hs.register("poppy")
            _, revoked = hs.register("daisy")
            assert hs.req("POST", API + "/logout", {}, revoked)[0] == 200

            def req(method, path, body=None, token=operator, want=200):
                code, result = hs.req(method, path, body, token)
                assert code == want, (method, path, code, result.get("errcode"), result.get("error"))
                return result

            def configure(deadline, enabled):
                req("POST", VALIDITY, {"user_id": user, "expiration_ts": deadline,
                                       "enable_renewal_emails": enabled})

            def addresses():
                return [email.message_from_bytes(p.read_bytes()) for p in mail.glob("*.eml")]

            def links():
                found = set()
                for message in addresses():
                    if message["Subject"] == "Confirm your homeserver account renewal":
                        assert message["To"] == "orchid@example.org"
                        body = message.get_payload(decode=True).decode()
                        match = re.search(r"https?://[^\s]+", body)
                        assert match
                        link = urllib.parse.urlsplit(match[0])
                        assert link.path == CLIENT + "/renew"
                        found.add(hs.url + link.path + "?" + link.query)
                return found

            def new_link(before):
                end = time.monotonic() + 20
                while time.monotonic() < end:
                    added = links() - before
                    if added:
                        assert len(added) == 1
                        return added.pop()
                    time.sleep(.025)
                raise AssertionError("Expected one renewal in the fixture mailbox")

            def verify_address():
                secret = "owned-mail"
                address = "orchid@example.org"
                proof = req("POST", API + "/account/3pid/email/requestToken", {
                    "email": address, "client_secret": secret, "send_attempt": 1,
                }, member)
                message, = addresses()
                assert message["To"] == address
                code = re.search(r"The code is: (\d{6})", message.get_payload(decode=True).decode())
                assert code
                data = {"client_secret": secret, "sid": proof["sid"]}
                req("POST", "/_matrix/client/unstable/add_threepid/email/submit_token",
                    {**data, "token": code[1]}, token=None)
                uia = req("POST", API + "/account/3pid/add", data, token=member, want=401)
                req("POST", API + "/account/3pid/add", {**data, "auth": {
                    "type": "m.login.password", "session": uia["session"],
                    "identifier": {"type": "m.id.user", "user": user}, "password": "pwpwpwpw",
                }}, token=member)

            now = lambda: int(time.time() * 1000)
            req("POST", VALIDITY, {"user_id": user}, want=400)
            req("POST", VALIDITY, {"user_id": user, "expiration_ts": now() + 90000,
                                   "enable_renewal_emails": True}, want=400)
            verify_address()
            hs.stop()
            hs.extra_config = delivery + policy + "1500\n"
            hs.start(binary=binary)
            day = req("POST", VALIDITY, {"user_id": user}, token=operator)["expiration_ts"]
            assert 119000 <= day - now() <= 120100
            req("POST", VALIDITY, {"user_id": user}, token=observer, want=403)
            req("POST", CLIENT + "/send_mail", {}, token=revoked, want=401)
            req("POST", CLIENT + "/send_mail", {}, token=None, want=401)
            def refused(token, why):
                answer = req("POST", CLIENT + "/send_mail", {}, token=token, want=400)
                assert answer["errcode"] == "M_INVALID_PARAM" and why in answer["error"], answer

            refused(observer, "does not expire")
            assert not links()
            configure(now() + 90000, True)
            refused(member, "too early")
            configure(now() + 12000, False)
            refused(member, "not renewed by mail")
            assert not links()
            configure(now() + 12000, True)
            expired = new_link(set())
            again = req("POST", CLIENT + "/send_mail", {}, token=member, want=429)
            assert 0 < again["retry_after_ms"] <= 300000, again
            time.sleep(1.65)
            assert confirm(expired, submit=True)[0] == 400
            hs.stop()

            hs.extra_config = delivery + policy + "300000\n"
            hs.start(binary=binary)
            first = links()
            configure(now() - 1, False)
            configure(now() - 1, True)
            req("GET", API + "/account/whoami", token=member, want=403)
            valid = new_link(first)
            assert confirm(valid, submit=False)[0] == 200
            assert confirm(valid, submit=False)[0] == 200
            # A request from a different account cannot send, read, or consume this account's link.
            req("POST", CLIENT + "/send_mail", {"user_id": user}, token=observer, want=400)
            assert links() == first | {valid}
            hs.stop()
            fixture.snapshot()
            hs.storage_url = fixture.restore("new")
            hs.start(binary=binary)
            assert links() == first | {valid}
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(lambda _: confirm(valid, submit=True)[0], range(2)))
            assert sorted(results) == [200, 400], results
            assert confirm(valid, submit=True)[0] == 400
            req("GET", API + "/account/whoami", token=member)

            previous = links()
            configure(now() + 17000, True)
            removed = new_link(previous)
            req("POST", API + "/account/3pid/delete", {"medium": "email", "address": "orchid@example.org"}, token=member)
            assert confirm(removed, submit=True)[0] == 400
            configure(now() - 1, False)
            req("GET", API + "/account/whoami", token=member, want=403)
            refused(member, "no email address")
            req("GET", API + "/account/whoami", token=observer)
            hs.stop()
            # External MAS owns validity. This route returns before contacting any provider.
            hs.extra_config += '\n[mas]\nenabled = true\nendpoint = "http://127.0.0.1:1"\nsecret = "unused-local-fixture"\n'
            hs.start(binary=binary)
            req("POST", CLIENT + "/send_mail", {}, token=member, want=404)
            req("POST", CLIENT + "/send_mail", {}, token=None, want=404)
            assert confirm(removed, submit=True)[0] == 404
            hs.stop()
            journal = Path(hs.log).read_text(errors="replace")
            for link in links():
                token = urllib.parse.parse_qs(urllib.parse.urlsplit(link).query)["token"][0]
                assert token not in journal
        finally:
            hs.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=("postgres", "sqlite", "mysql"))
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="asaroton-renewal-") as directory:
        scenario(args.backend, args.binary.resolve(), Path(directory))
    print(args.backend + ": account renewal, opt-in, expiry, mailbox ownership, single-use and restore passed")
