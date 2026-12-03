#!/usr/bin/env python3
"""Downloads are streamed from disk, not held in memory.

asaroton read a stored file whole into memory for each download, copied it, and copied it again
into the response: eight downloads at once of one 48 MiB file took 604 MB more for a moment,
and any user could repeat that with an upload of 100 MiB (tracker #156). The same held for
other servers' downloads over federation, in a multipart answer (four at once: 347 MB). On a throwaway server with a mock
server `remote`, Alice uploads a 48 MiB file and a small PNG, and the server's peak memory is
measured around each step:

  * eight downloads at once of the large file get it whole and unchanged, with its length,
    type and disposition, at little cost in memory;
  * a download that names a file name gets that name in its disposition;
  * the PNG still comes as `inline` with its type;
  * four federation downloads at once by `remote` get the file whole in a multipart answer of
    the length announced, at little cost in memory.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/mediastreamtest.py [--keep]     (--keep leaves the work directory and database)
"""
import base64, hashlib, json, os, threading, urllib.error, urllib.request

from fedlab import SERVER_NAME, check, run_lab

MIB = 1024 * 1024
SIZE = 48 * MIB
PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    alice, token = hs.register("alice")
    pid = hs.proc.pid

    def peak_mb():
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmHWM"):
                return int(line.split()[1]) // 1024
        return 0

    def reset_peak():
        with open(f"/proc/{pid}/clear_refs", "w") as f:
            f.write("5")

    def upload(data, name, ctype):
        r = urllib.request.Request(hs.url + f"/_matrix/media/v3/upload?filename={name}", data=data, method="POST")
        r.add_header("Authorization", "Bearer " + token)
        r.add_header("Content-Type", ctype)
        with urllib.request.urlopen(r, timeout=120) as resp:
            return json.loads(resp.read())["content_uri"].rsplit("/", 1)[1]

    def get(url, headers):
        """Status, headers and the SHA-256 and length of the body, read in pieces."""
        r = urllib.request.Request(url, headers=headers)
        digest, length, first = hashlib.sha256(), 0, b""
        try:
            with urllib.request.urlopen(r, timeout=120) as resp:
                while chunk := resp.read(MIB):
                    if not first:
                        first = chunk[:4096]
                    digest.update(chunk)
                    length += len(chunk)
                return resp.status, resp.headers, digest.hexdigest(), length, first
        except urllib.error.HTTPError as e:
            return e.code, e.headers, "", 0, e.read()[:4096]

    def at_once(n, fetch):
        reset_peak()
        before = peak_mb()
        results = [None] * n

        def one(i):
            results[i] = fetch()
        threads = [threading.Thread(target=one, args=(i,)) for i in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return results, peak_mb() - before

    data = os.urandom(SIZE)
    want = hashlib.sha256(data).hexdigest()
    big = upload(data, "big.bin", "application/octet-stream")
    del data
    small = upload(PNG, "dot.png", "image/png")
    auth = {"Authorization": "Bearer " + token}
    download = f"{hs.url}/_matrix/client/v1/media/download/{SERVER_NAME}"

    results, grew = at_once(8, lambda: get(f"{download}/{big}", auth))
    whole = [r for r in results if r[0] == 200 and r[2] == want and r[3] == SIZE]
    check(len(whole) == 8, f"eight downloads at once get the 48 MiB file whole ({len(whole)} of 8; {[r[0] for r in results]})")
    st, headers, _, _, _ = results[0]
    check(headers.get("Content-Length") == str(SIZE) and headers.get("Content-Type") == "application/octet-stream"
          and headers.get("Content-Disposition", "").startswith("attachment") and "big.bin" in headers.get("Content-Disposition", ""),
          f"with its length, type and disposition ({headers.get('Content-Length')}, {headers.get('Content-Type')}, {headers.get('Content-Disposition')})")
    check(headers.get("Access-Control-Allow-Origin") == "*", "and the CORS headers")
    check(grew < 150, f"at little cost in memory (peak +{grew} MB)")

    st, headers, digest, length, _ = get(f"{download}/{big}/other%20name.bin", auth)
    check(st == 200 and digest == want and "other%20name.bin" in headers.get("Content-Disposition", "").replace(" ", "%20"),
          f"a download that names a file gets that name ({st}, {headers.get('Content-Disposition')})")
    st, headers, _, length, first = get(f"{download}/{small}", auth)
    check(st == 200 and first == PNG and headers.get("Content-Type") == "image/png" and headers.get("Content-Disposition", "").startswith("inline"),
          f"the PNG comes inline with its type ({st}, {headers.get('Content-Type')}, {headers.get('Content-Disposition')})")

    def federation_download():
        uri = f"/_matrix/federation/v1/media/download/{big}"
        signed = {"method": "GET", "uri": uri, "origin": remote.name, "destination": remote.destination}
        auth = f'X-Matrix origin="{remote.name}",destination="{remote.destination}",key="ed25519:k1",sig="{remote.sign(signed)}"'
        r = urllib.request.Request(hs.fed + uri, headers={"Authorization": auth})
        with urllib.request.urlopen(r, timeout=120) as resp:
            body = resp.read()
            ctype, announced = resp.headers.get("Content-Type", ""), resp.headers.get("Content-Length")
        boundary = ctype.split("boundary=", 1)[-1].encode()
        parts = body.split(b"--" + boundary)
        # "", the JSON part, the file part, "--\r\n"
        file_part = parts[2].split(b"\r\n\r\n", 1)[1][:-2] if len(parts) >= 4 else b""
        return hashlib.sha256(file_part).hexdigest() == want, announced == str(len(body)), len(body)

    results, grew = at_once(4, federation_download)
    check(all(r and r[0] for r in results), f"four federation downloads at once get the file whole ({[r and r[0] for r in results]})")
    check(all(r and r[1] for r in results), f"in a multipart answer of the length announced ({[r and r[2] for r in results]})")
    check(grew < 150, f"at little cost in memory (peak +{grew} MB)")


if __name__ == "__main__":
    main()
