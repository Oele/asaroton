#!/usr/bin/env python3
"""TLS certificate files are read again when they change: a renewal (by certbot, or from any
other source) is served without a restart, and a broken file does not stop the server.

On a throwaway server whose client listener has TLS from two files that it looks at every
second (`tls_check_secs = 1`):

  * it serves the certificate it started with;
  * the optional HTTP listener directs GET and HEAD to the public HTTPS URL;
  * once the files are replaced by another certificate and key, new connections get the new
    one within seconds, from the same process, and the log says so at INFO;
  * a broken certificate file, and then a key that does not fit the certificate, leave the
    previous certificate in use, each with one WARN naming the files (not one at every look);
  * good files after that are loaded again.

Needs what scripts/fedlab.py needs, and python's `cryptography` or `openssl`. Takes about half a
minute.

Usage: scripts/tlsreloadtest.py [--keep]     (--keep leaves the work directories and database)
"""
import os, shutil, ssl, subprocess, tempfile, time

from functools import partial
from http.client import HTTPConnection
import urllib.error
from unittest.mock import patch

import fedlab
from local_client import local_client
from fedlab import check, run_lab, wait_for

CERTS = tempfile.mkdtemp(prefix="tlsreload-")
CERT, KEY = os.path.join(CERTS, "fullchain.pem"), os.path.join(CERTS, "privkey.pem")


def make_cert(name, directory):
    """A self-signed certificate for `name` and its key, written to `directory`; their paths."""
    cert, key = os.path.join(directory, f"{name}.crt"), os.path.join(directory, f"{name}.key")
    try:
        import datetime
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import ec
        from cryptography.x509.oid import NameOID
    except ImportError:
        subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-days", "2",
             "-subj", f"/CN={name}", "-addext", f"subjectAltName=DNS:{name}", "-keyout", key, "-out", cert],
            check=True, capture_output=True,
        )
        return cert, key
    private = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = datetime.datetime.now(datetime.timezone.utc)
    built = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(private.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=2))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(name)]), critical=False)
        .sign(private, hashes.SHA256())
    )
    with open(cert, "wb") as f:
        f.write(built.public_bytes(serialization.Encoding.PEM))
    with open(key, "wb") as f:
        f.write(private.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    return cert, key


def der(cert_file):
    with open(cert_file) as f:
        return ssl.PEM_cert_to_DER_cert(f.read())


def served(hs):
    """The certificate a new connection to the client listener gets (DER), or the error."""
    try:
        return ssl.PEM_cert_to_DER_cert(ssl.get_server_certificate(("127.0.0.1", hs.client_port), timeout=5))
    except Exception as e:
        return f"{type(e).__name__}: {e}"


def install(cert, key):
    """Puts a certificate and key in place as a deploy hook would: new files over the old ones."""
    for source, target in ((cert, CERT), (key, KEY)):
        shutil.copyfile(source, target + ".new")
        os.replace(target + ".new", target)


def main():
    first = make_cert("first.test", CERTS)
    second = make_cert("second.test", CERTS)
    install(*first)
    try:
        port = fedlab.free_port()
        run_lab(["unused"], partial(run, redirect_port=port),
                client_listener=f'tls_cert = "{CERT}"\ntls_key = "{KEY}"\ntls_check_secs = 1\n',
                extra_config=f'[listeners.http_redirect]\nbind = "127.0.0.1:{port}"\n')
    finally:
        if fedlab.KEEP or fedlab.failures:
            print(f"kept: {CERTS}")
        else:
            shutil.rmtree(CERTS, ignore_errors=True)


def run(hs, peers, redirect_port):
    first, second = (os.path.join(CERTS, f"{n}.test.crt") for n in ("first", "second"))
    second_key = os.path.join(CERTS, "second.test.key")
    first_key = os.path.join(CERTS, "first.test.key")
    pid = hs.proc.pid
    check(served(hs) == der(first), "the server serves the certificate it started with")
    check(hs.url.startswith("https://") and hs.req("GET", "/_matrix/client/versions")[0] == 200, "and answers over https")

    path = "/_matrix/client/versions?label=a%2Fb"
    conn = HTTPConnection("127.0.0.1", redirect_port, timeout=5)
    try:
        for method in ("GET", "HEAD"):
            conn.request(method, path)
            reply = conn.getresponse()
            check(reply.status == 308 and reply.getheader("Location") == f"https://{hs.name}{path}",
                  f"{method} preserves the path and query and uses the configured public host")
            reply.read()
        conn.request("POST", "/_matrix/client/v3/login", body=b"{}")
        reply = conn.getresponse()
        check(reply.status == 405 and reply.getheader("Location") is None, "the HTTP listener only serves browser redirects")
        reply.read()
    finally:
        conn.close()

    # The admin scripts dial the local socket and authenticate the public certificate name.
    listener = {"bind": f"127.0.0.1:{hs.client_port}", "tls_cert": first}
    with patch.dict(os.environ, {"SSL_CERT_FILE": first}):
        base, opener = local_client({"server_name": "first.test", "listeners": {"client": listener}})
        with opener.open(base + "/_matrix/client/versions", timeout=5) as reply:
            check(reply.status == 200, "the local admin client accepts the trusted public name")
        base, opener = local_client({"server_name": "wrong.test", "listeners": {"client": listener}})
        try:
            opener.open(base + "/_matrix/client/versions", timeout=5).close()
        except urllib.error.URLError as error:
            check(isinstance(error.reason, ssl.SSLCertVerificationError), "the admin client rejects a wrong certificate name")
        else:
            check(False, "the admin client accepted a wrong certificate name")

    install(second, second_key)
    check(wait_for(lambda: served(hs) == der(second), 10, 0.2), "replaced files are served to new connections within seconds")
    check(hs.proc.poll() is None and hs.proc.pid == pid, "by the same process: no restart")
    loaded = lambda: [line for line in hs.log_lines("loaded the changed TLS certificate") if " INFO " in line]
    wait_for(lambda: len(loaded()) == 1, 5, 0.1)
    lines = loaded()
    check(len(lines) == 1 and CERT in lines[0] and KEY in lines[0], f"the log says so at INFO, naming the files ({lines})")

    # A broken certificate file: the one served stays.
    with open(CERT, "w") as f:
        f.write("-----BEGIN CERTIFICATE-----\nnot a certificate\n-----END CERTIFICATE-----\n")
    warned = lambda: [line for line in hs.log_lines("cannot be loaded") if " WARN " in line]
    check(wait_for(lambda: len(warned()) == 1, 10, 0.2), "a broken certificate file is warned about")
    time.sleep(3)
    lines = warned()
    check(len(lines) == 1 and CERT in lines[0] and KEY in lines[0], f"once, naming the files, not at every look ({lines})")
    check(served(hs) == der(second), "and the previous certificate is still served")

    # A good certificate with a key that does not belong to it.
    shutil.copyfile(first, CERT)
    check(wait_for(lambda: len(warned()) == 2, 10, 0.2), "a key that does not fit the certificate is warned about")
    check(served(hs) == der(second), "and the previous certificate is still served")

    # Fixed.
    shutil.copyfile(first_key, KEY)
    check(wait_for(lambda: served(hs) == der(first), 10, 0.2), "good files after that are loaded again")
    check(wait_for(lambda: len(loaded()) == 2, 5, 0.1) and len(warned()) == 2, "with an INFO line, and no further warnings")
    check(hs.proc.poll() is None and hs.proc.pid == pid, "still the same process")


if __name__ == "__main__":
    main()
