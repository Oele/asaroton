#!/usr/bin/env python3
"""Room-admin grants through the Synapse admin API, federated between two disposable Asarotons.

Run python3 scripts/roomadminfedtest.py after building asaroton. Uses the same local PostgreSQL
role, PyNaCl and loopback ports as scripts/fedlab.py.
"""
import hmac
from urllib.parse import quote

from fedlab import SHARED_SECRET, run_pair, wait_for

API = "/_matrix/client/v3"
REGISTER = "/_synapse/admin/v1/register"


def ok(server, method, path, body=None, token=None):
    status, result = server.req(method, path, body, token)
    assert status == 200, (method, path, status, result.get("error"))
    return result


def admin(server):
    nonce = ok(server, "GET", REGISTER)["nonce"]
    name, password = "operator", "pwpwpwpw"
    message = "\0".join([nonce, name, password, "admin"]).encode()
    mac = hmac.new(SHARED_SECRET.encode(), message, "sha1").hexdigest()
    account = ok(server, "POST", REGISTER, {
        "nonce": nonce, "username": name, "password": password, "admin": True, "mac": mac,
    })
    return account["user_id"], account["access_token"]


def room_path(room):
    return f"{API}/rooms/{quote(room, safe='')}"


def promote_path(room):
    return f"/_synapse/admin/v1/rooms/{quote(room, safe='')}/make_room_admin"


def power(server, room, token):
    return ok(server, "GET", room_path(room) + "/state/m.room.power_levels/?format=event", token=token)


def join(server, room, via, token):
    path = f"{API}/join/{quote(room, safe='')}?server_name={quote(via.name, safe='')}"
    assert ok(server, "POST", path, {}, token)["room_id"] == room


def run(local, remote):
    operator, admin_token = admin(local)
    _, peer_admin = admin(remote)
    creator, owner_token = local.register("creator")
    manager, manager_token = local.register("manager")
    witness, peer_token = remote.register("witness")

    for version in ("11", "12"):
        alias_name = f"roomadmin-v{version}"
        room = ok(local, "POST", API + "/createRoom", {
            "room_version": version, "room_alias_name": alias_name,
            "preset": "public_chat" if version == "11" else "private_chat",
        }, owner_token)["room_id"]
        base = room_path(room)
        if version == "11":
            # Only a local member with power 73 will remain eligible to sign a grant.
            join(local, room, local, manager_token)
            content = power(local, room, owner_token)["content"]
            content["events"]["m.room.power_levels"] = 60
            content["users"][manager] = 73
            ok(local, "PUT", base + "/state/m.room.power_levels/", content, owner_token)
            reader, signing_user, target, level = manager_token, manager, witness, 73
            endpoint, body = promote_path(room), {"user_id": target}
        else:
            # The creator is privileged by the create event and absent from the numeric map.
            ok(local, "POST", base + "/invite", {"user_id": witness}, owner_token)
            reader, signing_user, target, level = owner_token, creator, operator, 100
            endpoint, body = promote_path(f"#{alias_name}:{local.name}"), {}

        join(remote, room, local, peer_token)
        if version == "11":
            ok(local, "POST", base + "/leave", {}, owner_token)
        before = power(local, room, reader)
        assert power(remote, room, peer_token)["event_id"] == before["event_id"]
        assert target not in before["content"].get("users", {})
        target_host, target_token = (remote, peer_token) if version == "11" else (local, admin_token)
        name_path = base + "/state/m.room.name/"
        status, _ = target_host.req("PUT", name_path, {"name": "Before the grant"}, target_token)
        assert status == 403, (version, status)

        for token, status in ((None, 401), (reader, 403)):
            got, result = local.req("POST", endpoint, body, token)
            assert got == status, (version, got, result)
        # The second homeserver has a real server admin, but its only joined user has no power.
        status, result = remote.req("POST", promote_path(room), {"user_id": witness}, peer_admin)
        assert status == 400 and result.get("error"), (version, status, result)
        assert power(remote, room, peer_token)["event_id"] == before["event_id"]
        assert power(local, room, reader)["event_id"] == before["event_id"]

        assert ok(local, "POST", endpoint, body, admin_token) == {}
        after = power(local, room, reader)
        expected = before["content"]
        expected.setdefault("users", {})[target] = level
        assert after["event_id"] != before["event_id"]
        assert after["sender"] == signing_user, (version, after["sender"], signing_user)
        assert after["content"] == expected, (version, after["content"], expected)

        def accepted_on_peer():
            peer_event = power(remote, room, peer_token)
            return (peer_event["event_id"] == after["event_id"] and peer_event["sender"] == signing_user
                    and peer_event["content"] == expected)

        assert wait_for(accepted_on_peer, 15, 0.1), f"v{version}: peer did not accept the grant"
        assert ok(local, "POST", endpoint, body, admin_token) == {}
        assert power(local, room, reader)["event_id"] == after["event_id"], "retry duplicated a grant"
        if version == "11":
            former, former_token = local.register("former_admin")
            flag = "/_synapse/admin/v1/users/" + quote(former, safe="") + "/admin"
            ok(local, "PUT", flag, {"admin": True}, admin_token)
            assert ok(local, "POST", endpoint, body, former_token) == {}
            ok(local, "PUT", flag, {"admin": False}, admin_token)
            assert ok(local, "GET", API + "/account/whoami", token=former_token)["user_id"] == former
            status, rejection = local.req("POST", endpoint, {"user_id": operator}, former_token)
            assert status == 403 and rejection.get("errcode") == "M_FORBIDDEN", (status, rejection)
            assert power(local, room, reader)["event_id"] == after["event_id"]
        else:
            member = base + "/state/m.room.member/" + quote(target, safe="") + "?format=event"
            invitation = ok(local, "GET", member, token=reader)
            assert invitation["sender"] == creator and invitation["content"]["membership"] == "invite"
            assert creator not in after["content"]["users"]
            join(local, room, local, admin_token)

            protected, protected_token = local.register("private_invites")
            config = f"{API}/user/{quote(protected, safe='')}/account_data/org.matrix.msc4155.invite_permission_config"
            for rule, expected_status in (("blocked_users", 403), ("ignored_users", 200)):
                ok(local, "PUT", config, {rule: ["*"]}, protected_token)
                status, result = local.req("POST", endpoint, {"user_id": protected}, admin_token)
                assert status == expected_status, (rule, status, result)
                if rule == "blocked_users":
                    assert result.get("errcode") == "ORG.MATRIX.MSC4155.M_INVITE_BLOCKED", result
                else:
                    assert result == {}, result
                assert power(local, room, reader)["event_id"] == after["event_id"], f"{rule} left a grant"
                member_path = base + "/state/m.room.member/" + quote(protected, safe="")
                assert local.req("GET", member_path, None, reader)[0] == 404, f"{rule} left an invitation"
                assert power(remote, room, peer_token)["event_id"] == after["event_id"]
        rename = ok(target_host, "PUT", name_path, {"name": "After the grant"}, target_token)
        assert rename.get("event_id"), "the promoted member must be able to administer the room"
        print(f"ok   v{version}: the grant federates and the promoted member can now rename the room")


if __name__ == "__main__":
    run_pair(run)
