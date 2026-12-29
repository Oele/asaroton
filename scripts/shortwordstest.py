#!/usr/bin/env python3
"""A search in plain text finds words of one or two characters where a language has them.

With `search.mode = "both"`, in a room with messages in Chinese, Japanese, Korean, Thai and English:

- a word of one or two characters is found in the middle of a sentence without spaces, with the
  right count, over pages, and it is what is to be highlighted;
- of two such words both have to be there, also when one is long;
- a term of two Latin letters is left out as before, unless it is all that there is to a word.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/shortwordstest.py [--keep]
"""
import urllib.parse, uuid

from fedlab import check, run_lab

q = urllib.parse.quote


def run(hs, peers):
    alice, a = hs.register("alice")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat"}, a)
    assert st == 200, r
    room = r["room_id"]
    texts = ["我们明天去北京开会", "北京的天气很好", "昨天在上海", "猫が好きです", "うちのねこは黒い", "내일 서울에서 만나요", "ฉันมีแมวสองตัว", "a word of qu and quality"]
    for text in texts:
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": text}, a)
        assert st == 200, r

    def search(term, limit=10):
        """The texts found over all pages, newest first, with the counts and the highlights."""
        found, counts, marks, more = [], set(), set(), ""
        for _ in range(10):
            st, r = hs.req("POST", f"/_matrix/client/v3/search{more}", {"search_categories": {"room_events": {
                "search_term": term, "order_by": "recent", "filter": {"limit": limit}}}}, a)
            assert st == 200, r
            page = r["search_categories"]["room_events"]
            found += [x["result"]["content"]["body"] for x in page["results"]]
            counts.add(page["count"])
            marks |= set(page["highlights"])
            if not page.get("next_batch"):
                break
            more = f"?next_batch={q(page['next_batch'])}"
        return found[::-1], counts, marks

    for term, expected in (("北京", texts[:2]), ("猫", texts[3:4]), ("ねこ", texts[4:5]), ("天", texts[:3]), ("서울", texts[5:6]), ("แมว", texts[6:7]), ("มี", texts[6:7])):
        found, counts, marks = search(term)
        check(found == expected and counts == {len(expected)} and marks == {term}, f"{term}: {len(found)} of {len(expected)}, count {counts}, to highlight {marks}")
    check(search("天", 1)[:2] == (texts[:3], {3}), "one at a time as well")
    for term, expected in (("北京 开会", texts[:1]), ("天气很好 北京", texts[1:2]), ("北京 上海", []), ("南京", [])):
        check(search(term)[0] == expected, f"{term}: {len(expected)} with both")
    check(search("qu")[0] == texts[7:] and search("ua")[0] == [], "two Latin letters are only found as a word")


if __name__ == "__main__":
    run_lab(["mock"], run, extra_config='[search]\nmode = "both"\n')
