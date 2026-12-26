#!/bin/bash
# Pinned node files and image imports shared by node.sh and agent.sh.

die() { echo "FAIL $*"; exit 1; }
pin() {  # pin FILE KEY...: one value of a JSON file
  python3 -c 'import json,sys
v=json.load(open(sys.argv[1]))
for k in sys.argv[2:]: v=v[k]
print(v)' "$@"
}
verify() {  # verify FILE ALGORITHM DIGEST BYTES
  [ "$(stat -c %s "$1")" = "$4" ] && echo "$3  $1" | "${2}sum" -c --status || die "$1 does not agree with its pin"
}
ctr() { "$BIN/k3s" ctr -n k8s.io "$@"; }
fetch() { [ -s "$2" ] && return 0; curl -fsSL --retry 3 -o "$2.part" "$1"; mv "$2.part" "$2"; }  # fetch URL FILE

install_gvisor() {
  local archive tmp dir file
  archive=$(pin "$ACQ/file-map.json" gvisor)
  verify "$archive" sha512 "$(pin "$COMMON" gvisor sha512)" "$(pin "$COMMON" gvisor bytes)"
  tmp=$(mktemp -d)
  zstd -dc "$archive" | tar -x -C "$tmp" --no-same-owner
  dir=$(dirname "$(find "$tmp" -type f -name runsc -print -quit)")
  [ -f "$dir/runsc" ] && [ -f "$dir/containerd-shim-runsc-v1" ] || die "the gVisor archive has no runsc and shim in one folder"
  # Keep the gvisor-bin directory next to runsc so it can start its sentry.
  (cd "$dir" && find . -type f | sed 's|^\./||' | while read -r file; do
    install -D -m 0755 "$file" "$BIN/$file"
    echo "$file"
  done) > "$STATE/gvisor.files"
  rm -rf "${tmp:?}"
  install -D -m 0644 "$SRC/deploy/runsc.toml" /etc/containerd/runsc.toml
}

install_k3s_files() {  # install_k3s_files BINARY AIRGAP_ARCHIVE
  local bin=$1 air=$2 link images=$K3S_DATA/agent/images/k3s-airgap-images-amd64.tar.zst
  verify "$bin" sha256 "$(pin "$PINS" k3s binary_sha256)" "$(pin "$PINS" k3s binary_bytes)"
  verify "$air" sha256 "$(pin "$PINS" k3s airgap_sha256)" "$(pin "$PINS" k3s airgap_bytes)"
  cmp -s "$bin" "$BIN/k3s" || install -m 0755 "$bin" "$BIN/k3s"
  # K3s imports each archive in agent/images at startup.
  cmp -s "$air" "$images" || install -D -m 0644 "$air" "$images"
  for link in kubectl crictl; do [ -e "$BIN/$link" ] || ln -s k3s "$BIN/$link"; done
  install -D -m 0644 "$SRC/deploy/config-v3.toml.tmpl" "$K3S_DATA/agent/etc/containerd/config-v3.toml.tmpl"
}

write_k3s_unit() {  # write_k3s_unit server|agent
  local role=$1
  # KillMode=process keeps the pods at a restart.
  printf '%s\n' '[Unit]' "Description=K3s $role (campaign harness)" 'Wants=network-online.target' 'After=network-online.target' \
    '[Service]' 'Type=notify' 'KillMode=process' 'Delegate=yes' 'LimitNOFILE=1048576' 'LimitNPROC=infinity' 'LimitCORE=infinity' \
    'TasksMax=infinity' 'TimeoutStartSec=0' 'Restart=always' 'RestartSec=5s' 'ExecStartPre=-/sbin/modprobe br_netfilter' \
    'ExecStartPre=-/sbin/modprobe overlay' "ExecStart=$BIN/k3s $role" '[Install]' 'WantedBy=multi-user.target' > "$UNIT"
}

load_image() {  # load_image NAME REFS_FILE
  local name=$1 archive=$IMG/$1.tar digest ref=runtime.local/$1
  [ -f "$archive" ] || archive=$IMG/app-$name.tar
  ctr images import "$archive" > /dev/null
  # With IfNotPresent, the kubelet needs the digest name in containerd.
  digest=$(ctr images ls | awk -v r="$ref:reviewed" '$1 == r {print $3}')
  [[ $digest == sha256:* ]] || die "containerd has no image $ref:reviewed after the import of $archive"
  ctr images tag --force "$ref:reviewed" "$ref@$digest" > /dev/null
  echo "$ref@$digest" >> "$2"
}
