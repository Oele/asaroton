#!/usr/bin/env python3
"""Check HTTP content negotiation on room data, small syncs and uploaded JSON files."""
import gzip
import json
from urllib.parse import quote
from urllib.request import Request, urlopen

from fedlab import run_lab


def scenario(hs, _peers):
    _, token = hs.register("reader")
    topic = "Room topic for the compression test. " * 120
    status, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"topic": topic}, token)
    assert status == 200
    room = quote(created["room_id"], safe="")

    def request(path, encoding, data=None):
        headers = {"Authorization": "Bearer " + token, "Accept-Encoding": encoding}
        if data is not None:
            headers["Content-Type"] = "application/json"
        with urlopen(Request(hs.url + path, data=data, headers=headers), timeout=15) as response:
            return response.headers, response.read()

    for version in ("r0", "v3"):
        path = f"/_matrix/client/{version}/rooms/{room}/state"
        headers, identity = request(path, "br;q=0, gzip;q=0")
        assert headers.get("Content-Encoding") is None
        assert "accept-encoding" in ",".join(headers.get_all("Vary")).lower()
        for accepted, expected in (("br;q=0.1, gzip", "gzip"), ("gzip;q=0.1, br", "br")):
            headers, encoded = request(path, accepted)
            assert headers.get("Content-Encoding") == expected and len(encoded) < len(identity)
            if expected == "gzip":
                assert any(e["content"].get("topic") == topic for e in json.loads(gzip.decompress(encoded)))

    headers, raw = request("/_matrix/client/v3/sync?timeout=0", "gzip")
    assert headers.get("Content-Encoding") == "gzip"
    initial = json.loads(gzip.decompress(raw))
    assert created["room_id"] in initial["rooms"]["join"]
    headers, raw = request("/_matrix/client/v3/sync?timeout=0&since=" + quote(initial["next_batch"]), "gzip, br")
    assert headers.get("Content-Encoding") is None and "next_batch" in json.loads(raw)

    for path, room_list in (
        ("/_matrix/client/unstable/org.matrix.simplified_msc3575/sync",
         {"ranges": [[0, 0]], "required_state": [["m.room.topic", ""]]}),
        ("/_matrix/client/v4/sync",
         {"range": [0, 0], "required_state": {"include": [{"type": "m.room.topic", "state_key": ""}]}}),
    ):
        data = json.dumps({"lists": {"one": {"timeline_limit": 1, **room_list}}}).encode()
        headers, raw = request(path, "gzip", data)
        assert headers.get("Content-Encoding") == "gzip"
        assert topic.encode() in gzip.decompress(raw)

    # A user-uploaded file can have the same content type as an API response.
    file_data = json.dumps({"topic": topic}).encode()
    _, raw = request("/_matrix/media/v3/upload?filename=topic.json", "identity", file_data)
    media = json.loads(raw)["content_uri"].removeprefix("mxc://")
    headers, raw = request("/_matrix/client/v1/media/download/" + media, "gzip, br")
    assert headers.get("Content-Encoding") is None and raw == file_data


run_lab(["unused"], scenario)
