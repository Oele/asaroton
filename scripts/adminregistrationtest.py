#!/usr/bin/env python3
"""Verify administrator invitation quotas through actual multi-stage registration requests."""
import argparse
import concurrent.futures
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

from fedlab import Homeserver, single_server
from oauthregistrationtest import (TERMS_STAGE, TERMS_VERSION, TERMS_URL, TOKEN_STAGE,
                                   browser_register, issue_invitation, valid)
from oauthtest import Browser
from mysql_lab import disposable_mysql
from roomadminfedtest import API, admin

TOKENS = "/_synapse/admin/v1/registration_tokens"


def exercise(hs):
    hs.extra_config += '\n[oauth]\nenabled = true\nregistration = true\n'
    hs.start()
    _, operator = admin(hs)
    observer, ordinary = hs.register("observer")
    hs.stop()
    hs.start(registration=f'enabled = true\nrequire_token = true\nterms = {{ version = "{TERMS_VERSION}", url = "{TERMS_URL}" }}')

    def request(method, path, body=None, token=operator, want=200):
        status, response = hs.req(method, path, body, token)
        assert status == want, (method, status, response.get("errcode"), response.get("error"))
        return response

    def begin(name):
        return request("POST", API + "/register", {"username":name, "password":"pwpwpwpw"}, None, 401)["session"]

    def stage(name, session, kind, token=None):
        auth = {"type":kind, "session":session}
        if token is not None:
            auth["token"] = token
        return hs.req("POST", API + "/register", {"username":name, "password":"pwpwpwpw", "auth":auth})

    request("GET", TOKENS, token=ordinary, want=403)
    generated = request("POST", TOKENS+"/new", {"length":26, "uses_allowed":0})
    assert len(generated["token"]) == 26 and not valid(hs,generated["token"])
    path = TOKENS + "/" + quote(generated["token"],safe="")
    request("PUT", path, {"uses_allowed":1})
    assert valid(hs,generated["token"])
    assert request("GET",TOKENS+"?valid=true")["registration_tokens"] == [request("GET",path)]

    # Two distinct UIA sessions compete for a single place before either has accepted terms.
    names = ("orange", "kumquat")
    sessions = [begin(name) for name in names]
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda p: stage(names[p], sessions[p],TOKEN_STAGE,generated["token"]),range(2)))
    assert all(status == 401 for status,_ in results)
    winners = [i for i,(_,r) in enumerate(results) if TOKEN_STAGE in r.get("completed",[])]
    assert len(winners) == 1
    winner = winners[0]
    state = request("GET",path)
    assert (state["pending"],state["completed"]) == (1,0) and not valid(hs,generated["token"])
    # The same session can submit the same token again with the quota fully reserved.
    status, again = stage(names[winner],sessions[winner],TOKEN_STAGE,generated["token"])
    assert status == 401 and TOKEN_STAGE in again["completed"]
    assert request("GET",path)["pending"] == 1
    accepted_since = int(time.time() * 1000)
    status, account = stage(names[winner],sessions[winner],TERMS_STAGE)
    assert status == 200 and account["user_id"] == f"@{names[winner]}:{hs.name}"
    state = request("GET",path)
    assert (state["pending"],state["completed"]) == (0,1)
    # The answer may have been lost: the last stage again gives it again, and takes no place.
    status, repeated = stage(names[winner],sessions[winner],TERMS_STAGE)
    assert status == 200 and repeated == account
    assert request("GET",path)["completed"] == 1
    request("PUT",path,{"uses_allowed":None})
    assert valid(hs,generated["token"])

    second = 1 - winner
    assert stage(names[second],sessions[second],TOKEN_STAGE,generated["token"])[0] == 401
    assert request("GET",path)["pending"] == 1
    request("DELETE",path)
    request("GET",path,want=404)
    assert not valid(hs,generated["token"])
    request("POST",TOKENS+"/new",{"token":generated["token"]})
    assert stage(names[second],sessions[second],TERMS_STAGE)[0] == 403
    assert request("GET",path)["completed"] == 0

    # The browser host consumes from the same quota without a classic UIA session.
    issuer = request("GET", "/_matrix/client/v1/auth_metadata", token=None)["issuer"]
    status, url, page = browser_register(Browser(), issuer, "lemon", "pwpwpwpw",
                                         generated["token"], accept_terms=True)
    assert status == 200 and url.startswith(issuer + "account") and f"@lemon:{hs.name}" in page
    assert request("GET",path)["completed"] == 1

    for user in [observer, account["user_id"], f"@lemon:{hs.name}"]:
        detail = request("GET", "/_synapse/admin/v2/users/" + quote(user, safe=""))
        if user == observer:
            assert detail["consent_version"] is None and detail["consent_ts"] is None
        else:
            assert detail["consent_version"] == TERMS_VERSION
            assert accepted_since - 1000 <= detail["consent_ts"] <= int(time.time() * 1000)
        assert detail["consent_server_notice_sent"] is None

    # Legacy CLI codes cannot be retrieved by the administrator. The original code still
    # works once through the same public registration flow.
    legacy = issue_invitation(hs)
    assert all(t["token"] != legacy for t in request("GET",TOKENS)["registration_tokens"])
    request("POST",TOKENS+"/new",{"token":legacy},want=400)
    sid = begin("orchard")
    assert stage("orchard",sid,TOKEN_STAGE,legacy)[0] == 401
    assert stage("orchard",sid,TERMS_STAGE)[0] == 200
    assert not valid(hs,legacy)

    # A registration that comes to nothing leaves the token as it was.
    hs.stop()
    hs.start(registration='enabled = true\nrequire_token = true\nminimum_password_length = 10')
    once = request("POST",TOKENS+"/new",{"uses_allowed":1})["token"]
    short = {"username":"quince", "password":"tooshort"}
    refused = request("POST", API + "/register", short, None, 400)
    assert refused["errcode"] == "M_WEAK_PASSWORD", refused
    nameless = {"username":"quince"}
    session = request("POST", API + "/register", nameless, None, 401)["session"]
    refused = request("POST", API + "/register", nameless | {"auth":{"type":TOKEN_STAGE,"session":session,"token":once}}, None, 400)
    assert refused["errcode"] == "M_MISSING_PARAM", refused
    state = request("GET",TOKENS + "/" + quote(once,safe=""))
    assert (state["pending"],state["completed"]) == (0,0) and valid(hs,once), state
    whole = {"username":"quince", "password":"long enough now"}
    session = request("POST", API + "/register", whole, None, 401)["session"]
    account = request("POST", API + "/register", whole | {"auth":{"type":TOKEN_STAGE,"session":session,"token":once}}, None)
    assert account["user_id"] == f"@quince:{hs.name}" and not valid(hs,once)
    hs.stop()
    log = Path(hs.log).read_text(errors="replace")
    assert generated["token"] not in log and legacy not in log and once not in log
    print("ok  invitation CRUD, quotas, live validity, simultaneous reservations, retries, revocation, failed registrations and legacy tokens")


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sqlite",action="store_true")
    p.add_argument("--mysql",action="store_true")
    args=p.parse_args()
    if args.sqlite:
        with tempfile.TemporaryDirectory(prefix="asaroton-reg-admin-") as work:
            hs=Homeserver(work,[])
            hs.sqlite_file=Path(work)/"registration.sqlite"
            hs.sqlite_file.touch(mode=0o600)
            try:
                exercise(hs)
            finally:
                hs.stop()
    elif args.mysql:
        with tempfile.TemporaryDirectory(prefix="asaroton-reg-mysql-") as work, disposable_mysql(Path(work)) as db:
            db.sql("CREATE DATABASE registration_test")
            hs=Homeserver(work,[])
            hs.storage_url=db.url("registration_test")
            try:
                exercise(hs)
            finally:
                hs.stop()
    else:
        with single_server([]) as hs:
            exercise(hs)
