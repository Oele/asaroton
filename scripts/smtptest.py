#!/usr/bin/env python3
"""Mail over SMTP (`[email] transport = "smtp"`), the way production sends it: plain SMTP to the
machine's own mail server on localhost, which passes it on.

emailtest.py covers the account side with mail written into a directory; this one runs a small
SMTP server on 127.0.0.1 and checks what arrives there:

- the code mail: envelope and headers from `from` to the address, the code in subject and body;
- a recipient the mail server refuses (550): no mail, a 500 for the client, the reason in the
  server log, and no wait before the next try;
- while a slow mail server takes its time, everything else goes on (tracker #629);
- after a refused resend the recipient can still confirm the previously delivered code.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/smtptest.py [--keep]
"""
import email, email.utils, re, socketserver, threading, time, urllib.parse
from concurrent.futures import ThreadPoolExecutor

from fedlab import changed, check, on_lab_port, query, run_lab

RECEIVED = []
REFUSED = {"<refused@example.org>"}
REJECTIONS = []
SLOW, TAKEN, GO_ON = "<slow@example.org>", threading.Event(), threading.Event()


class Smtp(socketserver.StreamRequestHandler):
    def w(self, line):
        self.wfile.write((line + "\r\n").encode())

    def handle(self):
        sender, rcpt = None, []
        self.w("220 smtp.lab.test ESMTP")
        while True:
            line = self.rfile.readline()
            if not line:
                return
            cmd = line.decode(errors="replace").strip()
            up = cmd.upper()
            if up.startswith(("EHLO", "HELO")):
                self.w("250-smtp.lab.test")
                self.w("250 8BITMIME")
            elif up.startswith("MAIL FROM:"):
                sender, rcpt = cmd[10:].strip(), []
                self.w("250 OK")
            elif up.startswith("RCPT TO:"):
                address = cmd[8:].strip()
                if address in REFUSED:
                    REJECTIONS.append(address)
                    self.w("550 5.1.1 no such user here")
                else:
                    rcpt.append(address)
                    self.w("250 OK")
            elif up == "DATA":
                self.w("354 go on")
                data = []
                while (l := self.rfile.readline()) and l not in (b".\r\n", b".\n"):
                    data.append(l)
                if SLOW in rcpt:
                    TAKEN.set()
                    GO_ON.wait(8)
                msg = email.message_from_bytes(b"".join(data))
                RECEIVED.append({"sender": sender, "rcpt": rcpt, "from": msg["From"], "to": msg["To"],
                                 "subject": msg["Subject"],
                                 "body": msg.get_payload(decode=True).decode(errors="replace")})
                self.w("250 queued")
            elif up == "QUIT":
                self.w("221 bye")
                return
            else:  # RSET, NOOP
                self.w("250 OK")


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


server = on_lab_port(lambda port: Server(("127.0.0.1", port), Smtp))
PORT = server.server_address[1]
threading.Thread(target=server.serve_forever, daemon=True).start()


def run(hs, peers):
    alice, a = hs.register("alice")

    def request(address, secret, attempt=1):
        return hs.req("POST", "/_matrix/client/v3/account/3pid/email/requestToken",
                      {"client_secret": secret, "email": address, "send_attempt": attempt}, a)

    st, delivered = request("ann@example.org", "secret-1")
    got = RECEIVED[-1] if RECEIVED else {}
    code = re.search(r"The code is: (\d{6})", got.get("body", ""))
    check(st == 200 and len(RECEIVED) == 1, f"the code mail went to the mail server over SMTP ({st}, {len(RECEIVED)} mail)")
    check(got.get("sender") == "<noreply@sender.test>" and got.get("rcpt") == ["<ann@example.org>"],
          f"envelope from the configured sender to the address ({got.get('sender')} -> {got.get('rcpt')})")
    check(email.utils.parseaddr(got.get("from") or "") == ("Lab homeserver", "noreply@sender.test")
          and email.utils.parseaddr(got.get("to") or "")[1] == "ann@example.org",
          f"and the same in the headers ({got.get('from')} -> {got.get('to')})")
    check(code and code.group(1) in (got.get("subject") or ""), "the same code is in the body and the subject")

    st, r = request("refused@example.org", "secret-2")
    check(st == 500 and len(RECEIVED) == 1, f"a recipient the mail server refuses: no mail, a 500 ({st}, {r.get('errcode')})")
    check(any("no such user here" in l for l in hs.log_lines("sending mail failed")), "and the server log says why")
    REFUSED.clear()
    st, r = request("refused@example.org", "secret-2")
    check(st == 200 and len(RECEIVED) == 2, f"when the server takes it again, so does the next request, at once ({st}, {r.get('errcode')})")

    _, r = hs.req("POST", "/_matrix/client/v3/createRoom", {}, a)
    room = urllib.parse.quote(r["room_id"], safe="")
    pool = ThreadPoolExecutor(1)
    slow = pool.submit(request, "slow@example.org", "secret-3")
    assert TAKEN.wait(30), "the mail server got no mail"
    begun = time.monotonic()
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{room}/send/m.room.message/t1", {"msgtype": "m.text", "body": "hello"}, a)
    took = time.monotonic() - begun
    GO_ON.set()
    check(st == 200 and took < 4, f"while the mail server takes its time, a message is sent ({st}, {took:.1f} s)")
    st, r = slow.result()
    sent = RECEIVED[-1]
    st2, r2 = hs.req("POST", "/_matrix/client/unstable/add_threepid/email/submit_token",
                     {"sid": r.get("sid"), "client_secret": "secret-3", "token": re.search(r"The code is: (\d{6})", sent["body"]).group(1)})
    check(st == 200 and sent["rcpt"] == [SLOW] and st2 == 200, f"and the code of that mail works ({st}, {st2}, {r2})")

    # Age just the delivered fixture past the one-minute resend interval; the count of the mailbox
    # is in memory.
    hs.stop()
    hs.start()
    proof = "purpose = 'add' AND medium = 'email' AND address = 'ann@example.org'"
    aged = changed("UPDATE threepid_sessions SET created_ts = created_ts - 120000, "
                   "last_sent_ts = last_sent_ts - 120000, expires_ts = expires_ts - 120000 "
                   f"WHERE {proof} AND send_attempt = 1")
    assert aged == 1 and code and delivered.get("sid"), "expected one delivered verification session"
    REFUSED.add("<ann@example.org>")
    st, _ = request("ann@example.org", "secret-1", attempt=2)
    check(st == 500 and REJECTIONS[-1:] == ["<ann@example.org>"] and len(RECEIVED) == 3,
          "the relay rejects the requested resend without delivering another code")
    check(query(f"SELECT send_attempt FROM threepid_sessions WHERE {proof}") == [["1"]],
          "the failed resend preserves the delivered attempt")
    st, confirmed = hs.req("POST", "/_matrix/client/unstable/add_threepid/email/submit_token",
                           {"sid": delivered["sid"], "client_secret": "secret-1", "token": code.group(1)})
    check(st == 200 and confirmed.get("success") is True, "the code from the first message still confirms")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra=f"""
[email]
enabled = true
from = "Lab homeserver <noreply@sender.test>"
smtp_host = "localhost"
smtp_port = {PORT}
""")
