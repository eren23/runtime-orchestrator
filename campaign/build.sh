#!/bin/bash
# build.sh ACQ_DIR [TARGET...]: BuildKit builds of the product images from verified acquisitions.
# Run as root on Ubuntu 24.04 from a clone in $SRC. ACQ_DIR is the output folder of `acquire.py fetch`.
# Results: $OUT/NAME.log, $OUT/NAME.rc ("exit seconds"), $OUT/digests.txt and, for the target repro, $OUT/repro.txt. Images: $IMG/NAME.tar (OCI archives).
# The base images come from their registries by digest, one time, on this host. BuildKit verifies each digest.
set -uo pipefail
ACQ=$1; shift
SRC=${SRC:-/root/src}; OUT=${OUT:-/root/results/build}; IMG=${IMG:-/bounded-output}; CTX=/approved/source
BK=/opt/runtime-buildkit; SOCK=unix:///run/runtime-buildkit/buildkitd.sock
mkdir -p "$OUT" "$IMG" /run/runtime-buildkit /approved
pin() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$ACQ/file-map.json" "$1"; }

if [ ! -x $BK/bin/buildkitd ]; then mkdir -p $BK && tar -xzf "$(pin buildkit)" -C $BK || exit 1; fi
if ! pgrep -x buildkitd >/dev/null; then
  setsid nohup $BK/bin/buildkitd --addr $SOCK --root /var/lib/runtime-buildkit > "$OUT/buildkitd.log" 2>&1 < /dev/null &
fi
for _ in $(seq 30); do $BK/bin/buildctl --addr $SOCK debug workers >/dev/null 2>&1 && break; sleep 1; done
$BK/bin/buildctl --addr $SOCK debug workers > "$OUT/workers.log" 2>&1 || { echo "buildkitd did not start"; exit 1; }

# The build context: the exact commit, plus the Go and npm inputs from the verified files only.
if [ ! -d $CTX/.acquired ]; then
  rm -rf $CTX && git clone -q "$SRC" $CTX && git -C $CTX checkout -q --detach "$(git -C "$SRC" rev-parse HEAD)" || exit 1
  python3 - "$ACQ/acquire-result.json" $CTX/.acquired/goproxy <<'PY' || exit 1
import json, os, sys, urllib.parse
rows = [r for r in json.load(open(sys.argv[1]))["rows"] if r["name"].startswith("go:")]
assert rows and all(r["ok"] for r in rows), "a Go module input did not verify"
for r in rows:  # the proxy URL path is the layout of a file GOPROXY
    target = os.path.join(sys.argv[2], urllib.parse.unquote(urllib.parse.urlsplit(r["url"]).path).lstrip("/"))
    os.makedirs(os.path.dirname(target), exist_ok=True)
    os.link(r["path"], target)
print("goproxy files", len(rows))
PY
  cp "$(pin 'npm:node_modules/typescript@5.9.3')" /approved/typescript-5.9.3.tgz
  npm cache add /approved/typescript-5.9.3.tgz --cache $CTX/.acquired/npm > "$OUT/npm-cache.log" 2>&1 || exit 1
fi

# build NAME DOCKERFILE TARGET OUTPUT [buildctl option...]
build() {
  local name=$1 file=$2 target=$3 output=$4 start=$SECONDS rc; shift 4
  echo "== $name start $(date -u +%FT%TZ)"
  timeout --kill-after=60 3600 $BK/bin/buildctl --addr $SOCK build --frontend dockerfile.v0 --local context=$CTX \
    --local dockerfile=$CTX/deploy --opt filename="$file" --opt target="$target" --opt platform=linux/amd64 \
    --opt build-arg:SOURCE_DATE_EPOCH="$E" --output "$output" "$@" > "$OUT/$name.log" 2>&1
  rc=$?; echo "$rc $((SECONDS - start))" > "$OUT/$name.rc"; echo "   $name rc=$rc seconds=$((SECONDS - start))"
  if [ $rc = 0 ] && [ -f "$IMG/$name.tar" ]; then
    echo "$name $(tar -xOf "$IMG/$name.tar" index.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["manifests"][0]["digest"])') $(stat -c %s "$IMG/$name.tar")" >> "$OUT/digests.txt"
  fi
}
oci() { echo "type=oci,name=runtime.local/$1:reviewed,dest=$IMG/$2.tar,rewrite-timestamp=true"; }
E=$(git -C $CTX log -1 --format=%ct)   # the time of creation of each image: the commit time, as in deploy/approval-inputs.json

TARGETS=" ${*:-all} "
want() { [[ $TARGETS == *" all "* || $TARGETS == *" $1 "* ]]; }
want control && build control source.Dockerfile control "$(oci control control)"
want runner && build runner source.Dockerfile smoke-runner "$(oci runner runner)"
# Reproducibility: each image again without the cache. The two digests of one image must be equal.
if want repro; then
  for t in control:control runner:smoke-runner; do
    n=${t%%:*}; build "$n-again" source.Dockerfile "${t#*:}" "$(oci "$n" "$n-again")" --no-cache
  done
  awk '{d[$1]=$2} END {for (n in d) if (n ~ /-again$/) { b=n; sub(/-again$/, "", b); print "repro", b, (d[b] != "" && d[b] == d[n]) ? "equal" : "different" }}' "$OUT/digests.txt" | sort | tee "$OUT/repro.txt"
fi
cat "$OUT/digests.txt" 2>/dev/null
