#!/usr/bin/env python3
"""URL previews of pages the site does not give: a refusal (a site firewall's "406 WAF
Forbidden") or an error page is not the page the user linked, so there is no preview, not one
titled after the error. An image that answers with an error is not stored as the preview image.

A preview is given again for an hour without fetching the page anew.

A page larger than the server reads (1 MB of HTML) is previewed from its beginning, where the
title and the og: tags are, not refused. A page that cannot be fetched is a 502, and the log
names the site's host and the reason, not the URL.

The lab: a small web server on localhost (allowed to the server for this test) with an article,
a page refused with 406, a redirect to that refusal, an article whose image is missing, and a
3 MB article.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/previewtest.py [--keep]
"""
import base64, json, threading, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fedlab import check, free_port, run_lab

PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
PORT = free_port()
AGENTS = set()
HITS, HITS_LOCK = {}, threading.Lock()  # requests per path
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
        elif self.path == "/kiln.png":
            self.answer(200, PNG, "image/png")
        elif self.path == "/waf":
            self.answer(406, b"<html><head><title>406 WAF Forbidden</title></head><body>Forbidden</body></html>")
        elif self.path == "/moved":
            self.answer(302, b"", headers={"Location": "/waf"})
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
        elif self.path == "/big":
            head = article("A very long catalogue", "/kiln.png").replace(b"</body></html>", b"")
            self.answer(200, head + b"<p>" + b"clay " * (3 * 1024 * 1024 // 5) + b"</p></body></html>")
        else:
            self.answer(404, b"<html><head><title>404 Not Found</title></head></html>")


threading.Thread(target=ThreadingHTTPServer(("127.0.0.1", PORT), Site).serve_forever, daemon=True).start()


def run(hs, peers):
    alice, a = hs.register("alice")

    def preview(path):
        url = urllib.parse.quote(SITE + path, safe="")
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
    st, r = preview("/waf")
    check(st == 200 and "og:title" not in r, f"a page the site refuses with 406 has no preview, not one titled after the refusal ({st}, {r})")
    lines = hs.log_lines("URL preview: none, the site answered with an error")
    check(lines and "406" in lines[-1] and "127.0.0.1" in lines[-1] and "/waf" not in lines[-1],
          f"the refusal is logged with the site's host and status, without the path ({lines[-1][-200:] if lines else None})")
    st, r = preview("/moved")
    check(st == 200 and "og:title" not in r, f"nor has a redirect that ends at the refusal ({st}, {r})")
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
    dead = free_port()
    url = urllib.parse.quote(f"http://127.0.0.1:{dead}/secret-path?token=abc", safe="")
    st, r = hs.req("GET", f"/_matrix/client/v1/media/preview_url?url={url}", None, a)
    lines = hs.log_lines("URL preview failed")
    check(st == 502 and lines and "127.0.0.1" in lines[-1] and "secret-path" not in lines[-1] and "token" not in lines[-1],
          f"an unreachable site: 502, logged by host without the URL ({st}, {lines[-1][-200:] if lines else None})")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
