#!/usr/bin/env python3
"""URL previews of pages the site does not give: a refusal (a site firewall's "406 WAF
Forbidden") or an error page is not the page the user linked, so there is no preview, not one
titled after the error. An image that answers with an error is not stored as the preview image.

A preview is given again for an hour without fetching the page anew.

A page larger than the server reads (1 MB of HTML) is previewed from its beginning, where the
title and the og: tags are, not refused; one whose tags come after more than that of scripts in its
head (YouTube comes near) is read until the head ends. A page that cannot be fetched is a 502, and the log
names the site's host and the reason, not the URL.

A page is read in the encoding that it names, in its header or in its first tags.

A link that leads to another host is followed, also when the new address names the host that it came
from (`youtu.be` does); one that ends at a page which is told to send the visitor back, a login or a
consent page, has no preview.

What a preview may take is limited (tracker #524): a page with thousands of og: properties gives a
small preview that still has its title, and a picture's type is not kept when it is long; ten
requests at once for one address fetch it once; eight pages at a time are fetched for one user, and
another user's preview does not wait for them, nor for what the first has waiting behind them; a page
that could not be fetched is not tried again at once; each user has a rate for the previews that
have to be made (429 beyond it), which one made before does not count towards; and the pictures are
held to `media.preview_pictures_max_mib` on disk, where those fetched longest ago go first and what
a user uploaded stays. A preview whose picture had to go is made anew.

The lab: a small web server on localhost (allowed to the server for this test) with an article,
a page refused with 406, a redirect to that refusal, an article whose image is missing, and a
3 MB article.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/previewtest.py [--keep]
"""
import base64, json, threading, time, urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fedlab import check, free_port, run_lab

PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
PORT = free_port()
AGENTS = set()
HITS, HITS_LOCK = {}, threading.Lock()  # requests per path
SLOW = {"now": 0, "most": 0}  # pages being sent slowly, and the most at once
SLOW_SECONDS = 3
PICTURE = 200 * 1024
SITE = f"http://127.0.0.1:{PORT}"


def article(title, image):
    return (f'<html><head><title>{title}</title><meta property="og:title" content="{title}">'
            f'<meta property="og:image" content="{image}"></head><body>text</body></html>').encode()


class Site(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def answer(self, status, body, ctype="text/html; charset=utf-8", headers=None):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        with HITS_LOCK:
            HITS[self.path] = HITS.get(self.path, 0) + 1
            AGENTS.add(self.headers.get("User-Agent", ""))
        if self.path == "/kiln":
            self.answer(200, article("Kiln opening on Saturday", "/kiln.png"))
        elif self.path == "/latin":
            self.answer(200, article("Caf\u00e9 Zo\u00eb", "/kiln.png").decode().encode("windows-1252"), "text/html; charset=ISO-8859-1")
        elif self.path == "/cyrillic":
            page = article("\u041c\u0438\u0440", "/kiln.png").decode().replace("<head>", '<head><meta http-equiv="Content-Type" content="text/html; charset=windows-1251">')
            self.answer(200, page.encode("windows-1251"), "text/html")
        elif self.path == "/kiln.png":
            self.answer(200, PNG, "image/png")
        elif self.path == "/waf":
            self.answer(406, b"<html><head><title>406 WAF Forbidden</title></head><body>Forbidden</body></html>")
        elif self.path == "/moved":
            self.answer(302, b"", headers={"Location": "/waf"})
        elif self.path == "/short":
            self.answer(303, b"", headers={"Location": f"{SITE}/kiln?v=1&feature=localhost"})
        elif self.path == "/closed":
            back = urllib.parse.quote(f"http://localhost:{PORT}/closed", safe="")
            self.answer(303, b"", headers={"Location": f"{SITE}/kiln?return_to={back}"})
        elif self.path.startswith("/kiln?"):
            self.answer(200, article("Kiln opening on Saturday", "/kiln.png"))
        elif self.path == "/glaze":
            self.answer(200, article("Glazes for beginners", "/gone.png"))
        elif self.path == "/tweet":
            # Described for Twitter (X) only, with a longer <title> that names the site.
            self.answer(200, b'<html><head><title>Clay News | Firing schedules</title>'
                             b'<meta name="twitter:title" content="Firing schedules for winter">'
                             b'<meta name="twitter:image" content="/kiln.png"></head></html>')
        elif self.path == "/linked":
            # Described only in schema.org JSON-LD, after the publisher's own entry.
            self.answer(200, b'<html><head><title>Clay News</title><script type="application/ld+json">'
                             b'{"@graph":[{"@type":"Organization","name":"Clay News"},'
                             b'{"@type":"NewsArticle","headline":"Raku evening on Friday",'
                             b'"description":"Bring gloves.","image":{"@type":"ImageObject","url":"/kiln.png"}}]}'
                             b'</script></head></html>')
        elif self.path == "/thread":
            # A forum page with only a <title>, offering oEmbed for itself.
            self.answer(200, b'<html><head><title>r/pottery</title>'
                             b'<link rel="alternate" type="application/json+oembed" href="/oembed?url=thread&amp;format=json">'
                             b'</head></html>')
        elif self.path == "/oembed?url=thread&format=json":
            self.answer(200, b'{"type":"rich","version":"1.0","title":"Glaze test tiles",'
                             b'"thumbnail_url":"/kiln.png","provider_name":"Clay Forum",'
                             b'"html":"<iframe src=\\"https://evil.example/\\"></iframe>"}',
                        "application/json")
        elif self.path == "/app":
            # A page that builds everything with JavaScript: nothing to preview.
            self.answer(200, b'<html><head><script src="/app.js"></script></head><body><div id="root"></div></body></html>')
        elif self.path == "/typed":
            self.answer(200, PNG, "image/" + "x" * 60_000)
        elif self.path == "/greedy":
            tags = [b'<meta property="og:a%d" content="%s">' % (n, b"clay " * 20) for n in range(6000)]
            tags[900] = b'<meta property="og:title" content="Too much to say">'
            self.answer(200, b"<html><head>" + b"".join(tags) + b"</head></html>")
        elif self.path.startswith("/slow"):
            with HITS_LOCK:
                SLOW["now"] += 1
                SLOW["most"] = max(SLOW["most"], SLOW["now"])
            time.sleep(SLOW_SECONDS)
            with HITS_LOCK:
                SLOW["now"] -= 1
            self.answer(200, f"<html><head><title>Slow {self.path}</title></head></html>".encode())
        elif self.path.startswith("/shelf"):
            self.answer(200, article(f"Shelf {self.path}", self.path.replace("/shelf", "/picture")))
        elif self.path.startswith("/picture"):
            self.answer(200, PNG + bytes(PICTURE), "image/png")
        elif self.path == "/scripts":
            head = article("Behind the scripts", "/kiln.png").replace(b"<head>", b"<head><script>" + b"clay();" * 200_000 + b"</script>")
            self.answer(200, head.replace(b"</body>", b"clay " * 1_000_000 + b"</body>"))
        elif self.path == "/big":
            head = article("A very long catalogue", "/kiln.png").replace(b"</body></html>", b"")
            self.answer(200, head + b"<p>" + b"clay " * (3 * 1024 * 1024 // 5) + b"</p></body></html>")
        else:
            self.answer(404, b"<html><head><title>404 Not Found</title></head></html>")


threading.Thread(target=ThreadingHTTPServer(("127.0.0.1", PORT), Site).serve_forever, daemon=True).start()


def run(hs, peers):
    alice, a = hs.register("alice")

    def preview(path, site=SITE):
        url = urllib.parse.quote(site + path, safe="")
        return hs.req("GET", f"/_matrix/client/v1/media/preview_url?url={url}", None, a)

    st, r = preview("/kiln")
    check(st == 200 and r.get("og:title") == "Kiln opening on Saturday" and str(r.get("og:image", "")).startswith("mxc://"),
          f"an article gets its title and image ({st}, {r.get('og:title')}, {r.get('og:image')})")
    again = preview("/kiln")
    check(again == (st, r) and HITS.get("/kiln") == 1 and HITS.get("/kiln.png") == 1,
          f"asked again, the same preview, without fetching the page or its image anew ({HITS.get('/kiln')}, {HITS.get('/kiln.png')}; tracker #154)")
    agents = sorted(AGENTS)
    check(len(agents) == 1 and agents[0].startswith("Mozilla/5.0 (compatible; asaroton-url-preview-bot/")
          and agents[0].endswith("; +https://asaroton.org/preview-fetcher/)"),
          f"the page and its image are fetched under the fetcher's own name, with the page about it ({agents})")
    for path, title in [("/latin", "Caf\u00e9 Zo\u00eb"), ("/cyrillic", "\u041c\u0438\u0440")]:
        st, r = preview(path)
        check(st == 200 and r.get("og:title") == title, f"a page that is not UTF-8 has its title as the page shows it ({st}, {r.get('og:title')})")
    st, r = preview("/waf")
    check(st == 200 and "og:title" not in r, f"a page the site refuses with 406 has no preview, not one titled after the refusal ({st}, {r})")
    lines = hs.log_lines("URL preview: none, the site answered with an error")
    check(lines and "406" in lines[-1] and "127.0.0.1" in lines[-1] and "/waf" not in lines[-1],
          f"the refusal is logged with the site's host and status, without the path ({lines[-1][-200:] if lines else None})")
    st, r = preview("/moved")
    check(st == 200 and "og:title" not in r, f"nor has a redirect that ends at the refusal ({st}, {r})")
    elsewhere = f"http://localhost:{PORT}"
    st, r = preview("/short", elsewhere)
    check(st == 200 and r.get("og:title") == "Kiln opening on Saturday",
          f"a short link has the preview of the page on the other host, which is told where the visitor came from ({st}, {r.get('og:title')})")
    st, r = preview("/closed", elsewhere)
    check(st == 200 and "og:title" not in r, f"but there is none of a page that is told to send the visitor back ({st}, {r})")
    st, r = preview("/nowhere")
    check(st == 200 and "og:title" not in r, f"nor a page that is not there ({st}, {r})")
    st, r = preview("/glaze")
    check(st == 200 and r.get("og:title") == "Glazes for beginners" and "og:image" not in r,
          f"an article whose image is missing keeps its title, without an image ({st}, {r.get('og:image')})")
    st, r = preview("/app")
    lines = hs.log_lines("URL preview: none, the page has no title")
    check(st == 200 and "og:title" not in r and lines and "/app" not in lines[-1],
          f"a page built by JavaScript has no preview, and the log says why ({st}, {r}, {lines[-1][-200:] if lines else None})")
    st, r = preview("/tweet")
    check(st == 200 and r.get("og:title") == "Firing schedules for winter" and str(r.get("og:image", "")).startswith("mxc://"),
          f"a page described for Twitter only gets that title and picture ({st}, {r.get('og:title')}, {r.get('og:image')})")
    st, r = preview("/linked")
    check(st == 200 and r.get("og:title") == "Raku evening on Friday" and r.get("og:description") == "Bring gloves."
          and str(r.get("og:image", "")).startswith("mxc://"),
          f"a page described only in JSON-LD gets the article's title, description and picture, not the publisher's ({st}, {r})")
    st, r = preview("/thread")
    check(st == 200 and r.get("og:title") == "Glaze test tiles" and r.get("og:site_name") == "Clay Forum"
          and str(r.get("og:image", "")).startswith("mxc://") and "iframe" not in json.dumps(r),
          f"a page that offers oEmbed gets its title, picture and provider from it, never its HTML ({st}, {r})")
    check(HITS.get("/oembed?url=thread&format=json") == 1 and not any(p.startswith("/oembed") and "kiln" in p for p in HITS),
          f"the oEmbed answer is asked once, and only for the page that offers it ({HITS})")
    st, r = preview("/big")
    check(st == 200 and r.get("og:title") == "A very long catalogue",
          f"a 3 MB page is previewed from its beginning ({st}, {r.get('og:title') or r})")
    st, r = preview("/scripts")
    check(st == 200 and r.get("og:title") == "Behind the scripts",
          f"one with 1.2 MB of scripts before its tags is read until its head ends ({st}, {r.get('og:title') or r})")
    dead = free_port()
    url = urllib.parse.quote(f"http://127.0.0.1:{dead}/secret-path?token=abc", safe="")
    st, r = hs.req("GET", f"/_matrix/client/v1/media/preview_url?url={url}", None, a)
    lines = hs.log_lines("URL preview failed")
    check(st == 502 and lines and "127.0.0.1" in lines[-1] and "secret-path" not in lines[-1] and "token" not in lines[-1],
          f"an unreachable site: 502, logged by host without the URL ({st}, {lines[-1][-200:] if lines else None})")
    limits(hs, alice, a)


def at_once(calls):
    """The answers of `calls`, made at the same time, each with how long it took."""
    answers = [None] * len(calls)

    def one(n):
        began = time.monotonic()
        answers[n] = (*calls[n](), time.monotonic() - began)

    threads = [threading.Thread(target=one, args=(n,)) for n in range(len(calls))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return answers


def limits(hs, alice, a):
    (_, b), (_, c) = hs.register("bob"), hs.register("carol")

    def preview(path, token=a, site=SITE):
        url = urllib.parse.quote(site + path, safe="")
        return hs.req("GET", f"/_matrix/client/v1/media/preview_url?url={url}", None, token)

    st, r = preview("/greedy")
    size = len(json.dumps(r))
    check(st == 200 and r.get("og:title") == "Too much to say" and size < 16 * 1024,
          f"a page with 6000 properties gives a small preview, with its title ({st}, {r.get('og:title')}, {size} bytes)")

    st, r = preview("/typed")
    check(st == 200 and r.get("og:image:type") == "application/octet-stream" and len(json.dumps(r)) < 500,
          f"a picture with a type of 60 kB is kept without it ({st}, {str(r)[:200]})")

    same = at_once([lambda: preview("/slow-same")] * 10)
    check(all(s == 200 and r.get("og:title") == "Slow /slow-same" for s, r, _ in same) and HITS["/slow-same"] == 1,
          f"ten requests at once for one address fetch the page once ({HITS['/slow-same']})")

    SLOW["most"] = 0
    calls = [lambda n=n: preview(f"/slow-{n}") for n in range(8)]

    def behind(token, wait):
        time.sleep(wait)
        return preview("/kiln?shared", token)

    # Eight slow pages for alice, then a link that waits behind them; bob asks for that link too.
    *hers, (sta, _, hertook), (st, r, took) = at_once(calls + [lambda: behind(a, 0.5), lambda: behind(b, 1)])
    check(all(s == 200 for s, _, _ in hers) and sta == 200 and SLOW["most"] == 8 and hertook > SLOW_SECONDS - 1,
          f"eight pages are fetched for one user at a time ({SLOW['most']}), the ninth waits ({hertook - 0.5:.1f} s)")
    check(st == 200 and took - 1 < SLOW_SECONDS - 2, f"another user who asks for that one does not ({st}, {took - 1:.1f} s)")

    # A site that answers only later: a listener that is not there yet.
    port = free_port()
    gone = f"http://127.0.0.1:{port}"
    st1, _ = preview("/kiln", site=gone)
    late = ThreadingHTTPServer(("127.0.0.1", port), Site)
    threading.Thread(target=late.serve_forever, daemon=True).start()
    before = HITS.get("/kiln", 0)
    st2, _ = preview("/kiln", site=gone)
    check(st1 == st2 == 502 and HITS.get("/kiln", 0) == before, f"a page that failed is not tried again at once ({st1}, {st2})")
    late.shutdown()

    def picture(mxc):
        r = urllib.request.Request(hs.url + "/_matrix/client/v1/media/download/" + mxc.removeprefix("mxc://"))
        r.add_header("Authorization", "Bearer " + a)
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, len(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, 0

    r = urllib.request.Request(hs.url + "/_matrix/media/v3/upload?filename=mine.png", data=PNG + bytes(PICTURE), method="POST")
    r.add_header("Authorization", "Bearer " + a)
    r.add_header("Content-Type", "image/png")
    with urllib.request.urlopen(r, timeout=30) as resp:
        uploaded = json.load(resp)["content_uri"]
    shelves = []
    for n in range(10):
        st, r = preview(f"/shelf{n}")
        assert st == 200, (n, st, r)
        shelves.append(r["og:image"])
    until = time.monotonic() + 10
    while (first := picture(shelves[0]))[0] != 404 and time.monotonic() < until:
        time.sleep(0.1)
    last, mine = picture(shelves[-1]), picture(uploaded)
    check(first[0] == 404 and last == (200, len(PNG) + PICTURE),
          f"the pictures keep to 1 MiB: the oldest is gone, the last is there ({first}, {last})")
    check(mine == (200, len(PNG) + PICTURE), f"what a user uploaded stays ({mine})")

    st, r = preview("/shelf0")
    check(st == 200 and r.get("og:image") not in (None, shelves[0]) and picture(r["og:image"])[0] == 200,
          f"the preview whose picture is gone gets a new one ({st}, {r.get('og:image')})")

    # A rate per user, over all their devices.
    hs.stop()
    hs.start(rate_limits="enabled = true\n[rate_limiting.previews]\nper_second = 0.01\nburst = 3")
    seen = [preview(f"/shelf{n}")[0] for n in (0, 1, 2)]
    st, r = preview("/shelf3")
    check(seen == [200] * 3 and st == 429 and r.get("errcode") == "M_LIMIT_EXCEEDED" and r.get("retry_after_ms", 0) > 1000,
          f"past the user's rate a preview is refused, with when to come back ({seen}, {st}, {r})")
    st, _ = preview("/shelf0")
    check(st == 200, f"one made before is given still ({st})")
    together = [s for s, _, _ in at_once([lambda: preview("/slow-together", c)] * 5)]
    twice = [preview(f"/kiln?c{n}", c)[0] for n in range(3)]
    check(together == [200] * 5 and twice == [200, 200, 429], f"five at once for one address count as one ({together}, {twice})")
    st, r = hs.req("POST", "/_matrix/client/v3/login", {
        "type": "m.login.password", "identifier": {"type": "m.id.user", "user": alice}, "password": "pwpwpwpw"})
    again = preview("/shelf4", r.get("access_token"))[0]
    check(again == 429, f"another device of the user gives no more ({again})")
    st, _ = preview("/shelf5", b)
    check(st == 200, f"another user has a rate of their own ({st})")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n',
            extra_config="[media]\npreview_pictures_max_mib = 1\n")
