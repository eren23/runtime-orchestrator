#!/usr/bin/env python3
"""Download each artifact of an acquisition inventory and compare its size and digest with the pin.

  acquire.py fetch INVENTORY.json OUT_DIR [JOBS]
  acquire.py self-test

`fetch` writes OUT_DIR/files/NNN-NAME, OUT_DIR/file-map.json (name to path, only the artifacts that agree) and
OUT_DIR/acquire-result.json. It exits 1 when one artifact does not agree. The product verifier
`scripts/verify_acquisition.py` can then examine the same files. Standard library only. Run it on the build host.
"""
import concurrent.futures, hashlib, json, re, sys, time, urllib.error, urllib.parse, urllib.request
from pathlib import Path

ACCEPT = ", ".join(["application/vnd.oci.image.manifest.v1+json", "application/vnd.oci.image.index.v1+json",
                    "application/vnd.docker.distribution.manifest.v2+json", "application/vnd.docker.distribution.manifest.list.v2+json"])


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


OPENER = urllib.request.build_opener(NoRedirect())


def challenge(header):
    """Token URL from a `WWW-Authenticate: Bearer` header of an OCI registry. Pure."""
    fields = dict(re.findall(r'(\w+)="([^"]*)"', header))
    query = {k: fields[k] for k in ("service", "scope") if k in fields}
    return fields["realm"] + ("?" + urllib.parse.urlencode(query) if query else "")


def file_name(index, name):
    return "%03d-%s" % (index, re.sub(r"[^A-Za-z0-9._@-]", "_", name)[-90:])


def open_url(url, headers, hops=5):
    """GET with redirects by hand: a redirect target (a storage URL) must not get the registry token."""
    for _ in range(hops):
        try:
            return OPENER.open(urllib.request.Request(url, headers=headers), timeout=60)
        except urllib.error.HTTPError as error:
            if error.code in (301, 302, 303, 307, 308):
                url = urllib.parse.urljoin(url, error.headers["Location"])
                headers = {k: v for k, v in headers.items() if k != "Authorization"}
            elif error.code == 401 and "Authorization" not in headers and error.headers.get("WWW-Authenticate", "").startswith("Bearer"):
                with urllib.request.urlopen(challenge(error.headers["WWW-Authenticate"]), timeout=30) as reply:
                    body = json.load(reply)
                headers = dict(headers, Authorization="Bearer " + (body.get("token") or body["access_token"]))
            else:
                raise
    raise ValueError("too many redirects")


def fetch_one(index, record, files):
    path, want = files / file_name(index, record["name"]), int(record["bytes"])
    row = {"name": record["name"], "url": record["url"], "path": str(path), "ok": False}
    start = time.monotonic()
    for attempt in range(3):
        digest, got = hashlib.new(record["algorithm"]), 0
        try:
            with open_url(record["url"], {"Accept": ACCEPT} if "/manifests/" in record["url"] else {}) as reply, open(path, "wb") as out:
                while got <= want:
                    chunk = reply.read(1 << 20)
                    if not chunk:
                        break
                    digest.update(chunk); out.write(chunk); got += len(chunk)
            row.update(bytes_got=got, ok=got == want and digest.hexdigest() == record["digest"], error=None)
            if not row["ok"]:
                row["digest_got"] = digest.hexdigest()
            break  # a wrong size or digest is a result, not a transport error
        except (OSError, ValueError, KeyError) as error:
            row["error"] = "%s: %s" % (type(error).__name__, str(error)[:200])
            time.sleep(2 * (attempt + 1))
    row["seconds"] = round(time.monotonic() - start, 2)
    return row


def fetch(inventory, out, jobs):
    records = json.loads(Path(inventory).read_text())
    files = Path(out) / "files"
    files.mkdir(parents=True, exist_ok=True)
    with concurrent.futures.ThreadPoolExecutor(jobs) as pool:
        rows = list(pool.map(lambda pair: fetch_one(pair[0], pair[1], files), enumerate(records)))
    bad = [r for r in rows if not r["ok"]]
    (Path(out) / "file-map.json").write_text(json.dumps({r["name"]: r["path"] for r in rows if r["ok"]}, indent=1))
    result = {"inventory": inventory, "records": len(rows), "agree": len(rows) - len(bad), "differ_or_failed": len(bad),
              "bytes": sum(r.get("bytes_got", 0) for r in rows), "failures": bad, "rows": rows}
    (Path(out) / "acquire-result.json").write_text(json.dumps(result, indent=1))
    print(json.dumps({k: v for k, v in result.items() if k != "rows"}, indent=1))
    return 1 if bad else 0


def self_test():
    header = 'Bearer realm="https://auth.docker.io/token",service="registry.docker.io",scope="repository:library/node:pull"'
    assert challenge(header) == "https://auth.docker.io/token?service=registry.docker.io&scope=repository%3Alibrary%2Fnode%3Apull"
    assert challenge('Bearer realm="https://ghcr.io/token"') == "https://ghcr.io/token"
    assert file_name(7, "go:github.com/A/b@v1.zip") == "007-go_github.com_A_b@v1.zip"
    print("acquire: OK")


if __name__ == "__main__":
    if sys.argv[1:2] == ["self-test"]:
        self_test()
    elif sys.argv[1:2] == ["fetch"] and len(sys.argv) in (4, 5):
        sys.exit(fetch(sys.argv[2], sys.argv[3], int(sys.argv[4]) if len(sys.argv) == 5 else 8))
    else:
        sys.exit(__doc__)
