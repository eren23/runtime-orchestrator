#!/bin/bash
# agent.sh SERVER_IP TOKEN_FILE [IMAGE ...]
# Run as root on a fresh Ubuntu 24.04 amd64 host. The default image is runner.
# SRC, ACQ and IMG match node.sh. Stage gvisor in ACQ/file-map.json (campaign/acquire.py). The K3s files come from the pins.
# Keep TOKEN_FILE at a root-only path that will be available when k3s-agent restarts.
set -euo pipefail

SRC=${SRC:-/root/src}; ACQ=${ACQ:-/root/acq}; IMG=${IMG:-/bounded-output}; OUT=${OUT:-/root/results/agent}
STATE=/var/lib/campaign-agent; BIN=/usr/local/bin
K3S_ETC=/etc/rancher/k3s; K3S_DATA=/var/lib/rancher/k3s; UNIT=/etc/systemd/system/k3s-agent.service
COMMON=$SRC/deploy/pins.json
PINS=$COMMON   # Match the ramp server running node.sh 1.37.
# shellcheck source=campaign/k3s-common.sh
source "$(dirname "${BASH_SOURCE[0]}")/k3s-common.sh"

[ "$#" -ge 2 ] || die "usage: agent.sh SERVER_IP TOKEN_FILE [IMAGE ...]"
[ -f "$2" ] && [ -s "$2" ] && [ -r "$2" ] || die "TOKEN_FILE must be a readable, nonempty file"
token_file=$(realpath "$2")
config=$(python3 -c 'import ipaddress, json, sys
ip = ipaddress.ip_address(sys.argv[1])
host = f"[{ip}]" if ip.version == 6 else str(ip)
print("server:", json.dumps(f"https://{host}:6443"))
print("token-file:", json.dumps(sys.argv[2]))' "$1" "$token_file")
# The agent uses the interface and address of its route to the server (the private network of the hosts).
read -r dev nip < <(ip -4 -o route get "$1" | awk '{for (i = 1; i < NF; i++) {if ($i == "dev") d = $(i + 1); if ($i == "src") a = $(i + 1)}} END {print d, a}')
[ -n "$dev" ] && [ -n "$nip" ] || die "no route to the server $1"
config+=$'\n'"node-ip: $nip"$'\n'"flannel-iface: $dev"
shift 2
[ "$#" -gt 0 ] || set -- runner
for image in "$@"; do
  [[ $image =~ ^[a-z0-9]+([._-]+[a-z0-9]+)*$ ]] || die "invalid image name $image"
  [[ -f "$IMG/$image.tar" || -f "$IMG/app-$image.tar" ]] || die "no archive for image $image in $IMG"
done
[ ! -e /etc/systemd/system/k3s.service ] || die "this host has a K3s server unit"

install -d -m 0700 "$STATE" "$K3S_ETC"
# The same K3s files as node.sh 1.37: the binary URL is in the pins, the airgap archive is a file of the same release.
url=$(pin "$PINS" k3s binary_url); bin=$STATE/dl/k3s; air=$STATE/dl/k3s-airgap-images-amd64.tar.zst; mkdir -p "$STATE/dl"
fetch "$url" "$bin"; fetch "${url%/k3s}/${air##*/}" "$air"
mkdir -p "$OUT"

echo "== gVisor $(pin "$COMMON" gvisor version)"
install_gvisor
echo "== K3s agent $(pin "$PINS" k3s version)"
install_k3s_files "$bin" "$air"
(umask 077; printf '%s\n' "$config" > "$K3S_ETC/config.yaml")
write_k3s_unit agent
systemctl daemon-reload
systemctl enable k3s-agent > /dev/null
timeout 900 systemctl restart k3s-agent || die "K3s agent did not start. Read journalctl -u k3s-agent"
grep -q 'runtimes\.runsc\]' "$K3S_DATA/agent/etc/containerd/config.toml" || die "containerd has no runsc handler"

: > "$OUT/image-refs.txt"
for image in "$@"; do load_image "$image" "$OUT/image-refs.txt"; done
echo "Image references: $OUT/image-refs.txt"
echo "PASS agent.sh"
