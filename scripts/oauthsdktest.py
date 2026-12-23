#!/usr/bin/env python3
"""Run Lithostroton's Matrix SDK and OAuth device-grant checks on a disposable HTTPS homeserver.

Set LITHOSTROTON_SDK_CHECK to the executable from the pinned Lithostroton checkout. With
LITHOSTROTON_SDK_QR=1 it also signs in with a QR code (the checker built with the cargo feature
`qr`, from Lithostroton 9cd0c46 on): two matrix-sdk clients over MSC4388 and MSC4108, both ways
round, each new device cross-signed by the existing one. That gives the account cross-signing
keys, which is why the account here is a fresh disposable one.
Run scripts/oauthsdktest.py with OpenSSL and the usual scripts/fedlab.py prerequisites.
"""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import shutil
import ssl
import subprocess
import sys
import tempfile
from urllib.parse import parse_qs, urlsplit

import fedlab


def issue_certificate(work):
    """Issue a client-listener certificate for 127.0.0.1 from a CA private to this run."""
    ca, cert, key = work / "ca.pem", work / "server.pem", work / "server.key"
    key_args = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]

    def openssl(*args):
        try:
            subprocess.run(["openssl", *args], cwd=work, check=True, capture_output=True, text=True, timeout=15)
        except FileNotFoundError:
            raise SystemExit("Install openssl to generate the lab TLS certificate.") from None
        except subprocess.CalledProcessError as e:
            raise SystemExit(f"openssl {args[0]} failed: {e.stderr.strip()}") from None

    openssl("req", "-x509", *key_args, "-days", "2", "-subj", "/CN=Disposable SDK lab CA",
            "-addext", "basicConstraints=critical,CA:TRUE,pathlen:0",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-addext", "subjectKeyIdentifier=hash",
            "-keyout", "ca.key", "-out", ca)
    openssl("req", "-new", *key_args, "-subj", "/CN=127.0.0.1", "-keyout", key, "-out", "server.csr")
    extensions = work / "server.ext"
    extensions.write_text("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
                          "extendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n"
                          "authorityKeyIdentifier=keyid,issuer\n")
    openssl("x509", "-req", "-in", "server.csr", "-CA", ca, "-CAkey", "ca.key", "-CAcreateserial",
            "-days", "2", "-sha256", "-extfile", extensions, "-out", cert)
    return ca, cert, key


def check_sdk(hs, sdk, ca):
    status, metadata = hs.req("GET", "/_matrix/client/v1/auth_metadata")
    if status != 200 or not isinstance(metadata, dict) or metadata.get("issuer") != hs.url + "/_lithostroton/":
        raise SystemExit(f"Expected the lab's loopback HTTPS issuer in auth_metadata (HTTP {status}).")
    for field in ("registration_endpoint", "authorization_endpoint", "token_endpoint",
                  "device_authorization_endpoint", "revocation_endpoint"):
        endpoint = metadata.get(field)
        if not isinstance(endpoint, str) or not endpoint.startswith(hs.url + "/"):
            raise SystemExit(f"The lab did not advertise a loopback HTTPS {field}.")

    username, password = "sdkcheck", secrets.token_urlsafe(24)
    status, account = hs.req("POST", "/_matrix/client/v3/register", {
        "username": username, "password": password, "auth": {"type": "m.login.dummy"}, "inhibit_login": True,
    })
    if status != 200 or account.get("user_id") != f"@{username}:{hs.name}":
        raise SystemExit(f"Disposable account registration failed (HTTP {status}).")

    env = dict(os.environ, SSL_CERT_FILE=str(ca), RUST_LOG="warn")
    env.pop("SSL_CERT_DIR", None)
    qr = os.environ.get("LITHOSTROTON_SDK_QR") == "1"
    limit = 600 if qr else 180
    try:
        result = subprocess.run([sdk, "--homeserver", hs.url, "--user", username, "--password", password,
                                 *(["--qr"] if qr else [])], env=env, timeout=limit)
    except subprocess.TimeoutExpired:
        raise SystemExit(f"SDK smoke test exceeded {limit} seconds.") from None
    if result.returncode:
        raise SystemExit(f"SDK smoke test exited with status {result.returncode}.")


def main():
    sdk_path = os.environ.get("LITHOSTROTON_SDK_CHECK")
    if not sdk_path:
        raise SystemExit("Set LITHOSTROTON_SDK_CHECK to the pinned lithostroton-sdk-check executable.")
    sdk = Path(sdk_path).expanduser().resolve()
    for binary in (sdk, Path(fedlab.BINARY)):
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise SystemExit(f"Missing or non-executable lab binary: {binary}")

    if fedlab.BACKEND == "postgres":
        db = urlsplit(fedlab.ADMIN_DB)
        overrides = {"host", "hostaddr", "service", "dbname"}.intersection(parse_qs(db.query, keep_blank_values=True))
        if db.scheme not in {"postgres", "postgresql"} or db.hostname not in {"localhost", "127.0.0.1", "::1"} or overrides:
            raise SystemExit("Use a loopback PostgreSQL DATABASE_URL for this lab.")
    for key in ("PGHOSTADDR", "PGSERVICE"):
        os.environ.pop(key, None)
    os.environ["NO_PROXY"] = os.environ["no_proxy"] = "*"

    with ExitStack() as cleanup:
        directory = tempfile.mkdtemp(prefix="asaroton-sdk-")
        cleanup.callback(shutil.rmtree, directory)
        ca, cert, key = issue_certificate(Path(directory))
        hs = fedlab.Homeserver(
            directory, [], federation_extra="disabled = true",
            extra_config="[oauth]\nenabled = true\ndevice_authorization = true",
            client_listener=f"tls_cert = {json.dumps(str(cert))}\ntls_key = {json.dumps(str(key))}",
            tls_context=ssl.create_default_context(cafile=str(ca)),
        )
        # On TLS the homeserver derives its public URL from its Matrix server name.
        hs.name = urlsplit(hs.url).netloc
        database = fedlab.create_storage(hs, hs.database)  # None: goes with the directory (SQLite)
        try:
            hs.start()
            check_sdk(hs, sdk, ca)
        finally:
            try:
                hs.stop()
            except BaseException:
                # The server may still need both its files and its database.
                cleanup.pop_all()
                print(f"kept: {directory}" + (f", database {database}" if database else ""))
                raise
            if database and not fedlab.drop_database(database) and sys.exc_info()[0] is None:
                raise SystemExit(f"Could not remove the disposable database {database}.")


if __name__ == "__main__":
    main()
