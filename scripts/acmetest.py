#!/usr/bin/env python3
"""A certificate from an ACME certificate authority (`acme = true`), from Pebble, Let's Encrypt's
test CA, in Docker, with a real TLS-ALPN-01 validation answered on Asaroton's own listener.

  * A throwaway server whose client listener has `acme = true` and no certificate gets one
    from Pebble for its server name (the default of `acme.domains`). Pebble's validation, a TLS
    handshake that offers only `acme-tls/1`, comes from inside the container to that listener
    and is answered there; nothing listens on port 80.
  * The certificate is for the server name and chains to Pebble's root (Pebble's directory is
    trusted through `acme.extra_ca_certs`); the listener offers HTTP/2 and HTTP/1.1, and the
    client API answers over the checked connection.
  * The account key and the certificate are kept in `acme.cache_dir` (`acme` in the data
    directory, readable by the server's user only), and a restart serves the same certificate
    without asking Pebble again.

Needs what scripts/fedlab.py needs, and a rootless Docker, whose containers reach this machine's
loopback at 10.0.2.2 (as Complement's do, see scripts/complement.sh), with the image
ghcr.io/letsencrypt/pebble (pulled when missing). Takes about half a minute.

Usage: scripts/acmetest.py [--keep]     (--keep leaves the work directory, database and container)
"""
import json, os, re, socket, ssl, subprocess, sys, urllib.request
from contextlib import contextmanager

import fedlab
from fedlab import check, wait_for

IMAGE = "ghcr.io/letsencrypt/pebble"
CONTAINER = f"asaroton-acmelab-{os.getpid()}"
# Where a rootless Docker's containers find this machine's loopback (slirp4netns).
HOST_LOOPBACK = "10.0.2.2"


def docker(*args, check_ok=True):
    result = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check_ok and result.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()}")
    return result


def configure_pebble(container, work, tls_port):
    """Direct validations to the lab server and copy out the directory's CA."""
    config = os.path.join(work, "pebble.json")
    docker("cp", f"{container}:/test/config/pebble-config.json", config)
    with open(config) as f:
        settings = json.load(f)
    settings["pebble"]["tlsPort"] = tls_port
    with open(config, "w") as f:
        json.dump(settings, f)
    docker("cp", config, f"{container}:/acmelab.json")
    ca = os.path.join(work, "pebble.minica.pem")
    docker("cp", f"{container}:/test/certs/pebble.minica.pem", ca)
    return ca


@contextmanager
def start_pebble(work, tls_port):
    """Yield the directory URL, management URL, CA file and ID of our Pebble container."""
    info = docker("info", "--format", "{{.SecurityOptions}}").stdout
    if "rootless" not in info:
        raise SystemExit("needs a rootless Docker (its containers reach this machine's loopback at 10.0.2.2)")
    if docker("image", "inspect", IMAGE, check_ok=False).returncode != 0:
        print(f"pulling {IMAGE}")
        docker("pull", IMAGE)
    # Processes outside fedlab can still bind a chosen port before Docker does.
    # Retry a RootlessKit "bind: address already in use" with fresh ports.
    for attempt in range(3):
        directory_port, management_port = fedlab.free_port(), fedlab.free_port()
        container = docker(
            "create", "--name", CONTAINER,
            "-p", f"127.0.0.1:{directory_port}:14000", "-p", f"127.0.0.1:{management_port}:15000",
            # The lab's server name, as Pebble's validation looks it up, is this machine.
            "--add-host", f"{fedlab.SERVER_NAME}:{HOST_LOOPBACK}",
            # Validate at once, and refuse no nonces at random: the test is about Asaroton.
            "-e", "PEBBLE_VA_NOSLEEP=1", "-e", "PEBBLE_WFE_NONCEREJECT=0",
            IMAGE, "-config", "/acmelab.json",
        ).stdout.strip()
        if not re.fullmatch(r"[0-9a-f]{64}", container):
            raise RuntimeError(f"docker create did not return a full container ID. Check whether {CONTAINER} remains.")
        retry = False
        try:
            ca = configure_pebble(container, work, tls_port)
            started = docker("start", container, check_ok=False)
            if started.returncode:
                if "address already in use" not in started.stderr or attempt == 2:
                    raise RuntimeError(f"docker start failed: {started.stderr.strip()}")
                print(f"A port was taken before Docker bound it ({directory_port}, {management_port}). Retrying.")
                retry = True
                continue
            directory = f"https://127.0.0.1:{directory_port}/dir"
            wait_for_pebble(container, directory, ca)
            yield directory, f"https://127.0.0.1:{management_port}", ca, container
            return
        finally:
            if not retry and (fedlab.KEEP or fedlab.failures):
                print("kept container:", container)
            else:
                docker("rm", "-f", container)


def wait_for_pebble(container, directory, ca):
    context = ssl.create_default_context(cafile=ca)

    def up():
        try:
            urllib.request.urlopen(directory, timeout=2, context=context).read()
            return True
        except Exception:
            return False

    if not wait_for(up, 30, 0.2):
        raise SystemExit(f"Pebble did not come up: {docker('logs', container, check_ok=False).stdout[-2000:]}")


def pebble_root(management, ca):
    """The root Pebble signs with (made new at each start of Pebble)."""
    context = ssl.create_default_context(cafile=ca)
    return urllib.request.urlopen(f"{management}/roots/0", timeout=5, context=context).read().decode()


def issued(container):
    """How many certificates Pebble has issued."""
    return docker("logs", container, check_ok=False).stdout.count("Issued certificate")


def handshake(hs, root, alpn):
    """A checked TLS connection to the client listener as `sender.test`: (certificate DER,
    protocol agreed on, the answer to GET /_matrix/client/versions over HTTP/1.1, or None)."""
    context = ssl.create_default_context(cadata=root)
    context.set_alpn_protocols(alpn)
    with socket.create_connection(("127.0.0.1", hs.client_port), timeout=10) as raw:
        with context.wrap_socket(raw, server_hostname=fedlab.SERVER_NAME) as tls:
            der, agreed = tls.getpeercert(binary_form=True), tls.selected_alpn_protocol()
            answer = None
            if agreed == "http/1.1":
                tls.sendall(f"GET /_matrix/client/versions HTTP/1.1\r\nHost: {fedlab.SERVER_NAME}\r\nConnection: close\r\n\r\n".encode())
                chunks = []
                while chunk := tls.recv(65536):
                    chunks.append(chunk)
                answer = b"".join(chunks).decode(errors="replace")
            return der, agreed, answer


def main():
    if not os.path.exists(fedlab.BINARY):
        raise SystemExit(f"{fedlab.BINARY} missing: run cargo build first")
    with fedlab.single_server([fedlab.Peer("unused")], keep_on_failure=True, client_listener="acme = true\n") as hs:
        with start_pebble(hs.work, hs.client_port) as (directory, management, ca, container):
            hs.extra_config = f'[acme]\ndirectory_url = "{directory}"\nextra_ca_certs = ["{ca}"]\ncontact = ["admin@{fedlab.SERVER_NAME}"]\n'
            hs.start()
            run(hs, hs.work, management, ca, container)
    print("\nFAILED" if fedlab.failures else "\nall passed")
    sys.exit(1 if fedlab.failures else 0)


def run(hs, work, management, ca, container):
    check(bool(hs.log_lines("listening (https, certificate from ACME)")), "the client listener serves with a certificate from ACME")
    root = pebble_root(management, ca)
    der, agreed, _ = handshake(hs, root, ["h2", "http/1.1"])
    check(agreed == "h2", f"the certificate is for the server name and chains to Pebble's root; HTTP/2 is offered ({agreed})")
    _, agreed, answer = handshake(hs, root, ["http/1.1"])
    check(agreed == "http/1.1" and answer is not None and " 200 " in answer.split("\r\n")[0] and '"versions"' in answer, "HTTP/1.1 too, and the client API answers over the checked connection")
    check(bool(hs.log_lines("answered the certificate authority's validation")), "Pebble's TLS-ALPN-01 validation was answered on the listener")
    check(bool(hs.log_lines("ACME: serving a new certificate")) and issued(container) == 1, f"one certificate issued ({issued(container)})")

    cache = os.path.join(work, "data", "acme")
    names = sorted(os.listdir(cache)) if os.path.isdir(cache) else []
    mode = os.stat(cache).st_mode & 0o777 if names else None
    check(mode == 0o700 and any(n.startswith("cached_account_") for n in names) and any(n.startswith("cached_cert_") for n in names), f"account key and certificate kept in data_dir/acme, private ({oct(mode or 0)}, {names})")

    hs.stop()
    hs.start()
    again, _, _ = handshake(hs, root, ["h2", "http/1.1"])
    check(again == der and issued(container) == 1, f"after a restart the same certificate is served, without asking again ({issued(container)} issued)")
    check(bool(hs.log_lines("ACME: serving the certificate obtained before")), "the log says it was taken from the cache")


if __name__ == "__main__":
    main()
