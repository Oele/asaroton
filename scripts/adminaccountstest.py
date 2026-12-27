#!/usr/bin/env python3
"""Exercise the administrator account browser and device lifecycle on a disposable homeserver."""
import argparse
import email
import hmac
import re
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

from fedlab import Homeserver, SHARED_SECRET, single_server
from roomadminfedtest import API, admin
from mysql_lab import disposable_mysql

A = "/_synapse/admin"
V2 = A + "/v2/users"
V3 = A + "/v3/users"


def exercise(server):
    operator, operator_token = admin(server)
    member, original_device = server.register("tangerine")
    retired, _ = server.register("oldname")

    def req(method, path, body=None, token=operator_token, want=200):
        status, data = server.req(method, path, body, token)
        assert status == want, (method, path, status, data.get("errcode"), data.get("error"))
        return data

    path = V2 + "/" + quote(member, safe="")
    old = V2 + "/" + quote(retired, safe="")
    req("GET", V3, token=None, want=401)
    req("GET", V3, token=original_device, want=403)
    req("PUT", old, {"deactivated": True})
    assert {u["name"] for u in req("GET", V3)["users"]} == {operator, member, retired}
    assert req("GET", V2)["total"] == 2
    assert req("GET", V2 + "?deactivated=true")["total"] == 3
    assert [u["name"] for u in req("GET", V3 + "?deactivated=true")["users"]] == [retired]
    assert req("GET", V3 + "?deactivated=false&admins=false")["users"][0]["name"] == member
    assert req("GET", V3 + "?not_user_type=support&not_user_type=")["total"] == 0
    assert req("GET", V3 + "?limit=1")["next_token"] == "1"
    assert req("GET", V3 + "?from=3") == {"users": [], "total": 3}
    req("GET", V3 + "?order_by=invalid", want=400)
    req("GET", V3 + "?limit=-1", want=400)
    listed = req("GET", V3 + "?name=tAnGeRiNe")["users"][0]
    detail = req("GET", path)
    assert listed["creation_ts"] // 1000 == detail["creation_ts"]
    assert isinstance(detail["threepids"], list) and isinstance(detail["external_ids"], list)

    li = req("POST", API + "/login", {"type":"m.login.password",
        "identifier":{"type":"m.id.user","user":member},"password":"pwpwpwpw",
        "device_id":"ORANGE", "refresh_token":True}, token=None)
    dpath = path + "/devices"
    req("POST", dpath, {"device_id":"PAPER"}, want=201)
    req("PUT", dpath + "/PAPER", {"display_name":"Paper tablet"})
    req("POST", dpath, {"device_id":"PAPER"}, want=201)
    assert req("GET", dpath + "/PAPER")["display_name"] == "Paper tablet"
    assert req("GET", dpath)["total"] == 3
    req("GET", dpath, token=original_device, want=403)
    req("DELETE", dpath + "/ORANGE", token=original_device, want=403)
    req("GET", API + "/account/whoami", token=li["access_token"])
    req("POST", path + "/delete_devices", {"devices":["ORANGE",10]}, want=400)
    req("GET", API + "/account/whoami", token=li["access_token"])
    req("DELETE", dpath + "/ORANGE")
    req("GET", dpath + "/ORANGE", want=404)
    req("GET", API + "/account/whoami", token=li["access_token"], want=401)
    req("POST", API + "/refresh", {"refresh_token":li["refresh_token"]}, token=None, want=401)
    assert req("GET", API + "/account/whoami", token=original_device)["user_id"] == member
    req("POST", path + "/delete_devices", {"devices":["ORANGE","PAPER"]})
    req("POST", path + "/delete_devices", {"devices":["PAPER"]})
    assert req("GET", dpath)["total"] == 1

    account_path = A + "/v1/users/" + quote(member, safe="")
    room = req("POST", API + "/createRoom", {}, token=original_device)["room_id"]
    assert req("GET", account_path + "/memberships")["memberships"][room] == "join"
    req("PUT", API + "/user/" + quote(member, safe="") + "/account_data/org.example.fruit",
        {"choice":"pear"}, token=original_device)
    data = req("GET", account_path + "/accountdata")["account_data"]
    assert data["global"]["org.example.fruit"] == {"choice":"pear"}
    assert req("GET", account_path + "/pushers") == {"total":0, "pushers":[]}
    whois_paths = [A + "/v1/whois/"] + [
        f"/_matrix/client/{version}/admin/whois/" for version in ("api/v1", "r0", "v3", "unstable")
    ]
    for whois in whois_paths:
        assert req("GET", whois + quote(member, safe=""), token=original_device)["user_id"] == member
        req("GET", whois + quote(operator, safe=""), token=original_device, want=403)
    req("GET", A + "/v1/username_available?username=tangerine", want=400)
    assert req("GET", A + "/v1/username_available?username=nectarine")["available"]
    history = lambda user, op: A + "/v1/users/" + quote(user, safe="") + "/" + op
    def count(user, op, since=0):
        response = req("GET", history(user, op) + "?from_ts=" + str(since))
        return next(iter(response.values()))

    search = A + "/v1/search_users/" + quote(operator, safe="") + "?term=tangerine"
    rows = req("GET", search)
    assert [r["name"] for r in rows] == [member] and "password_hash" not in rows[0]
    guest, guest_token = server.register("kiwi")
    base = API + "/rooms/" + quote(room, safe="")
    for attempt in range(2):
        req("POST", base + "/invite", {"user_id":guest}, token=original_device)
        req("POST", base + "/join", {}, token=guest_token)
        req("POST", base + "/leave", {}, token=guest_token)
    assert count(member, "sent_invite_count") == 2
    assert count(guest, "cumulative_joined_room_count") == 1
    assert count(guest, "cumulative_joined_room_count", int(time.time() * 1000) + 60_000) == 0
    req("GET", history(guest, "cumulative_joined_room_count"), want=400)
    validity = A + "/v1/account_validity/validity"
    body = {"user_id":guest, "expiration_ts":int(time.time() * 1000) + 1000}
    assert req("POST", validity, body)["expiration_ts"] == body["expiration_ts"]
    req("GET", API + "/account/whoami", token=guest_token)
    while time.time() * 1000 < body["expiration_ts"] + 30:
        time.sleep(0.03)
    assert req("GET", API + "/account/whoami", token=guest_token, want=403)["errcode"] == "ORG_MATRIX_EXPIRED_ACCOUNT"
    login = {"type":"m.login.password","identifier":{"type":"m.id.user","user":guest},"password":"pwpwpwpw"}
    assert req("POST", API + "/login", login, token=None, want=403)["errcode"] == "ORG_MATRIX_EXPIRED_ACCOUNT"
    req("POST", validity, {"user_id":guest, "expiration_ts":body["expiration_ts"]+60_000})
    assert req("GET", API + "/account/whoami", token=guest_token)["user_id"] == guest
    assert req("POST", API + "/login", login, token=None)["user_id"] == guest
    verify_account_types(server.name, req, path)
    verify_address_updates(server, req, path, member, original_device)
    print("ok  account browsing, authentication, device revocation, account types and verified identity updates")


def account_path(server_name, localpart):
    return V2 + "/" + quote(f"@{localpart}:{server_name}", safe="")


def verify_account_types(server_name, req, existing):
    typed = account_path(server_name, "kumquat")
    assert req("GET", existing)["user_type"] is None
    created = req("PUT", typed, {"user_type": "bot", "threepids": [], "external_ids": []}, want=201)
    assert created["user_type"] == "bot"
    assert req("PUT", typed, {"displayname": "Citrus"})["user_type"] == "bot"

    # A name can be taken out of use before anybody has it.
    reserved = account_path(server_name, "reserved")
    assert req("PUT", reserved, {"password": "pwpwpwpw", "deactivated": True}, want=201)["deactivated"]
    login = {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "reserved"}, "password": "pwpwpwpw"}
    req("POST", API + "/login", login, token=None, want=403)
    assert not req("PUT", account_path(server_name, "inuse"), {"deactivated": False}, want=201)["deactivated"]

    missing = account_path(server_name, "untouched")
    req("PUT", missing, {"user_type": "unknown"}, want=400)
    req("GET", missing, want=404)
    unverified_login = {"auth_provider": "test-issuer", "external_id": "subject"}
    req("PUT", missing, {"external_ids": [unverified_login]}, want=403)
    req("GET", missing, want=404)
    assert req("PUT", typed, {"user_type": "support"})["user_type"] == "support"

    challenge = req("GET", A + "/v1/register")["nonce"]
    parts = [challenge, "clementine", "pwpwpwpw", "notadmin", "bot"]
    signature = hmac.new(SHARED_SECRET.encode(), "\0".join(parts).encode(), "sha1").hexdigest()
    registration = {
        "nonce": challenge, "username": parts[1], "password": parts[2],
        "admin": False, "user_type": "bot", "mac": signature,
    }
    added = req("POST", A + "/v1/register", registration, token=None)
    assert req("GET", account_path(server_name, "clementine"))["user_type"] == "bot"

    kinds = req("GET", V3 + "?not_user_type=&order_by=user_type")["users"]
    assert [(u["name"], u["user_type"]) for u in kinds] == [
        (added["user_id"], "bot"), (f"@kumquat:{server_name}", "support"),
    ]
    only_bots = req("GET", V3 + "?not_user_type=&not_user_type=support")["users"]
    assert [u["name"] for u in only_bots] == [added["user_id"]]
    without_bots = req("GET", V3 + "?not_user_type=bot")["users"]
    assert {u["user_type"] for u in without_bots} == {None, "support"}


def verify_address_updates(server, req, path, member, member_token):
    # Prove mailbox ownership through the client first, using a local mail directory.
    with tempfile.TemporaryDirectory(prefix="asaroton-account-mail-") as mail:
        server.stop()
        server.extra_config += (
            '\n[email]\nenabled = true\nfrom = "Admin test <post@sender.test>"\n'
            f'transport = "directory"\ndirectory = "{mail}"\n'
        )
        server.start()
        typed = account_path(server.name, "kumquat")
        assert req("GET", typed)["user_type"] == "support"
        assert req("PUT", typed, {"user_type": None})["user_type"] is None
        address = "citrus@example.org"
        secret = "owned-test-address"
        requested = req(
            "POST", API + "/account/3pid/email/requestToken",
            {"client_secret": secret, "email": address, "send_attempt": 1}, token=member_token,
        )
        message = email.message_from_bytes(next(Path(mail).glob("*.eml")).read_bytes())
        code = re.search(r"The code is: (\d{6})", message.get_payload(decode=True).decode())
        assert code
        proof = {"sid": requested["sid"], "client_secret": secret}
        req("POST", "/_matrix/client/unstable/add_threepid/email/submit_token",
            {**proof, "token": code[1]}, token=None)
        challenge = req("POST", API + "/account/3pid/add", proof, token=member_token, want=401)
        auth = {
            "type": "m.login.password", "session": challenge["session"],
            "identifier": {"type": "m.id.user", "user": member}, "password": "pwpwpwpw",
        }
        req("POST", API + "/account/3pid/add", {**proof, "auth": auth}, token=member_token)
        before = req("GET", path)
        assert [row["address"] for row in before["threepids"]] == [address]
        req("PUT", path, {"threepids": before["threepids"], "external_ids": []})

        fields = {"displayname": "must-not-change", "user_type": "bot"}
        unverified_address = {"medium": "email", "address": "unverified@example.org"}
        unverified_login = {"auth_provider": "issuer", "external_id": "new"}
        req("PUT", path, {**fields, "threepids": [unverified_address]}, want=403)
        req("PUT", path, {**fields, "threepids": [], "external_ids": [unverified_login]}, want=403)
        after = req("GET", path)
        assert all(after[k] == before[k] for k in ("displayname", "threepids", "external_ids", "user_type"))
        assert req("PUT", path, {"threepids": []})["threepids"] == []
        assert req("GET", API + "/account/3pid", token=member_token)["threepids"] == []


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite", action="store_true", help="use a fresh SQLite file")
    parser.add_argument("--mysql", action="store_true", help="use a fresh local MySQL database")
    args = parser.parse_args()
    if args.sqlite:
        with tempfile.TemporaryDirectory(prefix="asaroton-account-admin-") as work:
            hs = Homeserver(work, [])
            hs.sqlite_file = Path(work) / "accounts.sqlite"
            hs.sqlite_file.touch(mode=0o600)
            try:
                hs.start()
                exercise(hs)
            finally:
                hs.stop()
    elif args.mysql:
        with tempfile.TemporaryDirectory(prefix="asaroton-accounts-mysql-") as work, disposable_mysql(Path(work)) as db:
            db.sql("CREATE DATABASE account_test")
            hs = Homeserver(work, [])
            hs.storage_url = db.url("account_test")
            try:
                hs.start()
                exercise(hs)
            finally:
                hs.stop()
    else:
        with single_server([]) as hs:
            hs.start()
            exercise(hs)
