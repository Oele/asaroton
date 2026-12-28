#!/usr/bin/env python3
"""The deprecated unauthenticated media endpoints, frozen (tracker issue 119).

Matrix v1.11 replaced `/_matrix/media/{r0,v3}/download` (with and without a file name) and
`/thumbnail` with authenticated endpoints, and asks servers to "freeze" the old ones: media
stored before the freeze stays reachable there, nothing newer is, and nothing is fetched for
them. `[media] legacy_unauthenticated` is `frozen` by default, or `open` or `off`.

The lab starts with the endpoints `open`: Alice uploads a picture, reserves a media ID
(`/create`) and has a picture of the mock server `mock` fetched over the authenticated
endpoint. Then the server is restarted with the default and

  * records the freeze once, at that first frozen start, and keeps it across restarts;
  * serves the old upload and the remote picture cached before the freeze over all three
    legacy paths and r0, thumbnails included (one made only now, from the file here), without
    asking `mock`;
  * answers 404 M_NOT_FOUND, with or without a token, for an upload made after the freeze
    (served over the authenticated endpoints), for the reserved ID uploaded after it, and for
    an unknown ID;
  * never fetches remote media for them: not a single request reaches `mock`, neither over
    federation nor its own legacy paths, and nothing is logged for those requests;
  * keeps remote media fetched over the authenticated endpoint after the freeze out of them,
    the thumbnail too;
  * with `legacy_frozen_since` set, takes that time instead of the recorded one, and still
    fetches nothing;
  * `off`: 404 for everything, the authenticated endpoints unchanged;
  * `open`: as before v1.11, remote media fetched for anyone; what it cached stays out once
    frozen again.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/legacymediatest.py [--keep]
"""
import json, struct, time, urllib.error, urllib.request, zlib

from fedlab import SERVER_NAME, check, query, run_lab

OPEN = '\n[media]\nlegacy_unauthenticated = "open"\n'
FROZEN = ""  # the default
OFF = '\n[media]\nlegacy_unauthenticated = "off"\n'


def frozen_since(when):
    return f"\n[media]\nlegacy_frozen_since = {when}\n"


def png(width, height, shade):
    """A PNG of width x height pixels; `shade` makes pictures of the same size differ."""

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    rows = b"".join(b"\x00" + b"".join(bytes((x % 256, y % 256, shade)) for x in range(width)) for y in range(height))
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")


def run(hs, peers):
    mock = peers["mock"]
    remote = {name: ("image/png", png(64, 48, shade)) for shade, name in enumerate(["cachedbefore", "neverfetched", "fetchedafter", "futurefreeze", "fetchedopen", "openthumb"])}
    mock.serve_media(remote)
    _, token = hs.register("alice")

    def get(path, auth=None):
        """(status, body, headers): the body as JSON for an error, else bytes."""
        r = urllib.request.Request(hs.url + path)
        if auth:
            r.add_header("Authorization", "Bearer " + auth)
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, resp.read(), resp.headers
        except urllib.error.HTTPError as e:
            body = e.read()
            try:
                body = json.loads(body)
            except ValueError:
                pass
            return e.code, body, e.headers

    def upload(data):
        r = urllib.request.Request(hs.url + "/_matrix/media/v3/upload?filename=pic.png", data=data, method="POST")
        r.add_header("Authorization", "Bearer " + token)
        r.add_header("Content-Type", "image/png")
        with urllib.request.urlopen(r, timeout=30) as resp:
            return json.loads(resp.read())["content_uri"].rsplit("/", 1)[1]

    def reserve():
        st, r = hs.req("POST", "/_matrix/media/v1/create", {}, token)
        assert st == 200, r
        return r["content_uri"].rsplit("/", 1)[1]

    def complete(media_id, data):
        r = urllib.request.Request(hs.url + f"/_matrix/media/v3/upload/{SERVER_NAME}/{media_id}?filename=late.png", data=data, method="PUT")
        r.add_header("Authorization", "Bearer " + token)
        r.add_header("Content-Type", "image/png")
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.status

    def legacy_paths(server, media_id):
        return {
            "download": f"/_matrix/media/v3/download/{server}/{media_id}",
            "download with a file name": f"/_matrix/media/v3/download/{server}/{media_id}/other.png",
            "r0 download": f"/_matrix/media/r0/download/{server}/{media_id}",
            "thumbnail": f"/_matrix/media/v3/thumbnail/{server}/{media_id}?width=32&height=32&method=crop",
            "r0 thumbnail": f"/_matrix/media/r0/thumbnail/{server}/{media_id}?width=96&height=96&method=crop",
        }

    def authenticated(server, media_id, thumbnail=False):
        if thumbnail:
            return get(f"/_matrix/client/v1/media/thumbnail/{server}/{media_id}?width=32&height=32&method=crop", token)
        return get(f"/_matrix/client/v1/media/download/{server}/{media_id}", token)

    def secured(headers):
        """The headers that the specification recommends for all content."""
        policy = headers.get("Content-Security-Policy") or ""
        return headers.get("Cross-Origin-Resource-Policy") == "cross-origin" and policy.startswith("sandbox; default-src 'none';")

    def served(server, media_id, data, what):
        """Every legacy path answers 200: the file itself, or a PNG thumbnail."""
        results = []
        for name, path in legacy_paths(server, media_id).items():
            st, body, headers = get(path)
            if "thumbnail" in name:
                good = st == 200 and body[:4] == b"\x89PNG"
            else:
                good = st == 200 and body == data
            good = good and secured(headers)
            if not good:
                results.append(f"{name}: {st} {body if isinstance(body, dict) else ''}")
        check(not results, f"{what}: served over every legacy path {results}")

    def refused(server, media_id, what, auth=None):
        """Every legacy path answers 404 M_NOT_FOUND."""
        results = []
        for name, path in legacy_paths(server, media_id).items():
            st, body, _ = get(path, auth)
            if not (st == 404 and isinstance(body, dict) and body.get("errcode") == "M_NOT_FOUND"):
                results.append(f"{name}: {st} {body if isinstance(body, dict) else len(body)}")
        check(not results, f"{what}: 404 M_NOT_FOUND over every legacy path {results}")

    def recorded():
        return [int(v) for (v,) in query("SELECT value FROM server_settings WHERE name = 'media_legacy_frozen_since'")]

    def restart(extra):
        hs.stop()
        hs.start(extra)

    # ---- open, as before: what is stored now is from before the freeze
    old = png(64, 48, 200)
    old_id = upload(old)
    pending_id = reserve()
    st, body, _ = authenticated(mock.name, "cachedbefore")
    check(st == 200 and body == remote["cachedbefore"][1], f"open: a remote picture is fetched over the authenticated endpoint ({st})")
    served(SERVER_NAME, old_id, old, "open: an upload")
    check(recorded() == [], "open: no freeze is recorded")
    open_done = int(time.time() * 1000)

    # ---- frozen (the default)
    restart(FROZEN)
    started = int(time.time() * 1000)
    since = recorded()
    check(len(since) == 1 and open_done <= since[0] <= started, f"the first frozen start records the freeze ({since}, between {open_done} and {started})")
    said = hs.log_lines("unauthenticated media endpoints frozen")
    check(len(said) == 1 and "since=" in said[0], f"and says so in the log, once at the start ({len(said)} lines)")
    asked = len(mock.media_asked())

    served(SERVER_NAME, old_id, old, "frozen: an upload from before the freeze")
    served(mock.name, "cachedbefore", remote["cachedbefore"][1], "frozen: a remote picture cached before the freeze")
    check(len(mock.media_asked()) == asked, f"without asking the remote server ({mock.media_asked(asked)})")

    new = png(64, 48, 100)
    new_id = upload(new)
    refused(SERVER_NAME, new_id, "frozen: an upload after the freeze")
    refused(SERVER_NAME, new_id, "the same with a token", token)
    st, body, headers = authenticated(SERVER_NAME, new_id)
    check(st == 200 and body == new, f"which the authenticated endpoint serves ({st})")
    st, body, of_thumbnail = authenticated(SERVER_NAME, new_id, thumbnail=True)
    check(st == 200 and body[:4] == b"\x89PNG", f"with its thumbnail ({st})")
    check(secured(headers) and secured(of_thumbnail), f"both with the recommended headers ({dict(headers)})")
    refused(SERVER_NAME, new_id, "and the legacy endpoints still not, the thumbnail made now included")

    check(complete(pending_id, new) == 200, "an ID reserved before the freeze is uploaded to after it")
    refused(SERVER_NAME, pending_id, "frozen: the reserved ID uploaded after the freeze")
    refused(SERVER_NAME, "nosuchmedia", "frozen: an unknown local ID")

    refused(mock.name, "neverfetched", "frozen: remote media not here")
    refused(mock.name, "notevenonthemock", "frozen: remote media nobody has")
    check(mock.media_asked(asked) == [], f"no request for media reached the remote server ({mock.media_asked(asked)})")
    check(hs.log_lines("neverfetched") == [] and hs.log_lines("notevenonthemock") == [], "and nothing about those requests is logged")

    st, body, _ = authenticated(mock.name, "fetchedafter")
    check(st == 200 and body == remote["fetchedafter"][1], f"frozen: a remote picture is fetched over the authenticated endpoint ({st})")
    asked = len(mock.media_asked())
    refused(mock.name, "fetchedafter", "but cached after the freeze, it stays out of the legacy endpoints")
    check(mock.media_asked(asked) == [], "nothing more is asked of the remote server")

    # ---- the freeze is kept
    restart(FROZEN)
    check(recorded() == since, f"a later start keeps the recorded freeze ({recorded()})")
    served(SERVER_NAME, old_id, old, "after a restart: the upload from before the freeze")
    refused(SERVER_NAME, new_id, "after a restart: the upload after the freeze")

    # ---- a freeze time of the operator's
    restart(frozen_since("2000-01-01T00:00:00Z"))
    refused(SERVER_NAME, old_id, "frozen since 2000: the old upload too")
    restart(frozen_since("2100-01-01T00:00:00+01:00"))
    served(SERVER_NAME, new_id, new, "frozen since 2100: the new upload")
    asked = len(mock.media_asked())
    refused(mock.name, "futurefreeze", "frozen since 2100: remote media not here")
    check(mock.media_asked(asked) == [], "is still not fetched")
    check(recorded() == since, "the configured time leaves the recorded one alone")

    # ---- off
    restart(OFF)
    check(any("unauthenticated media endpoints off" in line for line in hs.log_lines("endpoints off")), "off: the log says so at the start")
    asked = len(mock.media_asked())
    refused(SERVER_NAME, old_id, "off: the upload from before the freeze")
    refused(mock.name, "cachedbefore", "off: the remote picture cached before the freeze")
    refused(mock.name, "neverfetched", "off: remote media not here")
    check(mock.media_asked(asked) == [], "off: nothing is fetched")
    st, body, _ = authenticated(SERVER_NAME, old_id)
    check(st == 200 and body == old, f"off: the authenticated endpoint serves the upload ({st})")
    st, body, _ = authenticated(mock.name, "cachedbefore", thumbnail=True)
    check(st == 200 and body[:4] == b"\x89PNG", f"off: and a remote thumbnail ({st})")

    # ---- open
    restart(OPEN)
    served(SERVER_NAME, new_id, new, "open: the upload after the freeze")
    asked = len(mock.media_asked())
    st, body, _ = get(f"/_matrix/media/v3/download/{mock.name}/fetchedopen")
    check(st == 200 and body == remote["fetchedopen"][1], f"open: remote media is fetched for anyone ({st})")
    st, body, _ = get(f"/_matrix/media/v3/thumbnail/{mock.name}/openthumb?width=32&height=32&method=crop")
    check(st == 200 and body[:4] == b"\x89PNG", f"open: and thumbnailed ({st})")
    check(len(mock.media_asked(asked)) == 2, f"open: the remote server was asked for both ({mock.media_asked(asked)})")

    # ---- frozen again: what the open endpoints cached is from after the freeze
    restart(FROZEN)
    check(recorded() == since, "frozen again: the freeze recorded at first is kept")
    refused(mock.name, "fetchedopen", "frozen again: remote media cached while open")
    refused(mock.name, "openthumb", "frozen again: the remote picture thumbnailed while open")
    served(SERVER_NAME, old_id, old, "frozen again: the upload from before the freeze")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=OPEN)
