#!/usr/bin/env python3
"""The speakers of an announcement room come into it when the server starts.

  * whoever refuses all invitations is made a speaker too, and so is whoever has those of everybody
    ignored: both are in the room and can speak there;
  * what goes wrong with one speaker does not keep the others out, nor the server from starting. The
    log has one ERROR line, with the room, the account and the reason;
  * nor does an administrator with as much power in the room as the server's own account: what
    cannot be set there is in the log, until they give that power up;
  * invitations from others stay as those users have set.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/announcementspeakertest.py [--keep]
"""
from urllib.parse import quote

from fedlab import SERVER_NAME, check, run_lab
from roomadminfedtest import admin, ok, promote_path

API = "/_matrix/client/v3"
SPEAKERS = ("banned", "blocks", "ignores", "plain")


def user(name):
    return f"@{name}:{SERVER_NAME}"


def configured(names):
    speakers = ", ".join(f'"{user(name)}"' for name in names)
    return f'[[server_announcements.rooms]]\nid = "news"\nroom_name = "News"\nallowed_user_ids = [{speakers}]\n'


def run(hs, peers):
    operator, access = admin(hs)
    tokens = {name: hs.register(name)[1] for name in (*SPEAKERS, "somebody")}

    def give_up_power():
        levels = ok(hs, "GET", at + "/state/m.room.power_levels/", token=access)
        del levels["users"][operator]
        ok(hs, "PUT", at + "/state/m.room.power_levels/", levels, access)
        ok(hs, "POST", at + "/leave", {}, access)

    def restart(names):
        hs.stop()
        hs.extra_config = configured(names)
        hs.start()

    def errors():
        return [line for line in hs.log_lines("announcement room") if " ERROR " in line]

    restart(["banned"])
    room = ok(hs, "GET", "/_synapse/admin/v1/server_announcements/news", token=access)["room_id"]
    at = f"{API}/rooms/{quote(room, safe='')}"

    # An administrator in the room bans one who may speak, and leaves it as it was.
    ok(hs, "POST", promote_path(room), {"user_id": operator}, access)
    ok(hs, "POST", at + "/join", {}, access)
    ok(hs, "POST", at + "/ban", {"user_id": user("banned")}, access)
    give_up_power()

    ok(hs, "PUT", f"{API}/user/{quote(user('blocks'))}/account_data/m.invite_permission_config", {"default_action": "block"}, tokens["blocks"])
    ok(hs, "PUT", f"{API}/user/{quote(user('ignores'))}/account_data/org.matrix.msc4155.invite_permission_config",
       {"ignored_users": ["*"]}, tokens["ignores"])
    check(not errors(), "nothing is wrong so far")

    restart(SPEAKERS)
    check(True, "the server starts")
    st = hs.req("POST", f"/_synapse/admin/v1/deactivate/{quote(user('_server_announcements'))}", {}, access)[0]
    check(st == 403, f"an administrator cannot deactivate the account that made the room ({st})")
    joined = ok(hs, "GET", at + "/joined_members", token=tokens["plain"])["joined"]
    for name, what in (("plain", "a speaker"), ("blocks", "one who refuses all invitations"), ("ignores", "one who has them ignored")):
        st, r = hs.req("PUT", f"{at}/send/m.room.message/{name}", {"msgtype": "m.text", "body": "hello"}, tokens[name])
        check(user(name) in joined and st == 200, f"{what} is in the room and can speak ({user(name) in joined}, {st} {r.get('errcode')})")
    said = errors()
    check(user("banned") not in joined and len(said) == 1 and all(text in said[0] for text in ("news", user("banned"), "banned from the room")),
          f"one who is banned is not, and the log says so once ({len(said)} lines)")

    other = ok(hs, "POST", API + "/createRoom", {}, tokens["somebody"])["room_id"]
    st, r = hs.req("POST", f"{API}/rooms/{quote(other, safe='')}/invite", {"user_id": user("blocks")}, tokens["somebody"])
    check((st, r.get("errcode")) == (403, "M_INVITE_BLOCKED"), f"invitations of others are still refused ({st}, {r.get('errcode')})")
    ok(hs, "POST", f"{API}/rooms/{quote(other, safe='')}/invite", {"user_id": user("ignores")}, tokens["somebody"])
    invited = ok(hs, "GET", API + "/sync?timeout=0", token=tokens["ignores"]).get("rooms", {}).get("invite", {})
    check(not invited, "and still ignored")

    ok(hs, "POST", promote_path(room), {"user_id": operator}, access)
    ok(hs, "POST", at + "/join", {}, access)
    before = len(errors())
    restart(SPEAKERS)
    st, _ = hs.req("GET", "/_matrix/client/versions")
    check(st == 200, f"the server starts when an administrator has all power in the room ({st})")
    said = [line for line in errors()[before:] if "m.room.power_levels" in line]
    check(len(said) == 1 and "news" in said[0] and operator in said[0], f"the log says what cannot be set there ({len(said)} lines)")
    st, r = hs.req("PUT", f"{at}/send/m.room.message/again", {"msgtype": "m.text", "body": "hello"}, tokens["plain"])
    check(st == 200, f"a speaker can still speak ({st} {r.get('errcode')})")
    give_up_power()
    before = len(errors())
    restart(SPEAKERS)
    said = errors()[before:]
    check(len(said) == 1 and user("banned") in said[0], f"all is set again when that power is given up ({len(said)} lines)")


if __name__ == "__main__":
    run_lab(["mock"], run)
