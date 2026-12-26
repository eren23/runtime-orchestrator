#!/bin/bash
# node.sh 1.36|1.37|down
# One K3s server with gVisor and Agent Sandbox on a fresh Ubuntu 24.04 amd64 host. Run it as root.
# A single node uses 1.37, which is v1.37.1+k3s1 (deploy/pins.json).
# A node of an HA cluster uses 1.36, which is v1.36.5+k3s1 (deploy/ha-alpha/pins.json).
# 1.36 takes the two K3s files from $ACQ/file-map.json. 1.37 downloads them and compares them with deploy/pins.json.
# Inputs: $SRC (clone), $ACQ (output of acquire.py), $IMG (OCI archives of build.sh). Results: $OUT.
# APPS is an optional list of application image names, for example the lab-step image of a lab.
# For HA set K3S_DISABLE=coredns,local-storage,metrics-server,servicelb,traefik and
# NODE_LABELS=runtime.local/role=control or =worker (internal/runtime/kubernetes/spec.go:47).
# For HA put cluster-init, server and token into /etc/rancher/k3s/config.yaml.d/ before the first start.
# For the ramp of campaign/ramp.py, set RAMP_SERVER_TAINT=1 here and in plane.sh. Start at least one agent before plane.sh up.
# `down` stops K3s and removes the files of this script. It does not touch Docker, $ACQ, $IMG or $OUT.
set -euo pipefail
MODE=${1:-}
SRC=${SRC:-/root/src}; ACQ=${ACQ:-/root/acq}; IMG=${IMG:-/bounded-output}; OUT=${OUT:-/root/results/node}
STATE=/var/lib/campaign-node   # records of this script: K3s version, restart stamp, gVisor file list, downloads
BIN=/usr/local/bin             # deploy/runsc.toml:1 fixes /usr/local/bin/runsc
K3S_ETC=/etc/rancher/k3s; K3S_DATA=/var/lib/rancher/k3s; UNIT=/etc/systemd/system/k3s.service
AUDIT_DIR=/var/log/k3s-audit   # harness choice: a folder of its own, outside the K3s data folder.
# The runsc shim keeps its state in /run/containerd/runsc/NAMESPACE. deploy/runsc.toml sets no other root.
RUNSC_BASE=/run/containerd/runsc; RUNSC_ROOT=$RUNSC_BASE/k8s.io
mkdir -p "$OUT" "$STATE"; exec > >(tee -a "$OUT/node.log") 2>&1

# shellcheck source=campaign/k3s-common.sh
source "$(dirname "${BASH_SOURCE[0]}")/k3s-common.sh"
k() { $BIN/k3s kubectl "$@"; }
FAILS=0
check() {  # check NAME COMMAND...: one witness with a PASS or FAIL line
  local name=$1; shift
  if "$@" >> "$OUT/checks.log" 2>&1; then echo "PASS $name"; else echo "FAIL $name"; FAILS=$((FAILS + 1)); fi
}
kill_tree() { local c; for c in $(pgrep -P "$1" || true); do kill_tree "$c"; done; kill -9 "$1" 2>/dev/null || true; }

down() {  # The steps of k3s-killall.sh and k3s-uninstall.sh. This script does not use the K3s installer, so those files do not exist.
  local p l t
  systemctl disable --now k3s 2>/dev/null || true
  # Only the shims of K3s match. The shims of Docker are in /usr/bin, and they stay.
  for p in $(pgrep -f "k3s/data/[^/]*/bin/containerd-shim|$BIN/containerd-shim-runsc-v1" || true); do kill_tree "$p"; done
  pkill -9 -f "runsc.*$RUNSC_BASE" || true
  awk '$2 ~ "^(/run/k3s|/var/lib/rancher/k3s|/var/lib/kubelet|/run/netns/cni-|/run/containerd/runsc)" {print $2}' /proc/self/mounts |
    sort -r | xargs -r -n1 umount -f || true
  ip netns show 2>/dev/null | awk '/^cni-/ {print $1}' | xargs -r -n1 ip netns delete || true
  for l in $(ip -o link show | awk -F': ' '/master cni0/ {sub(/@.*/, "", $2); print $2}') cni0 flannel.1 kube-ipvs0; do
    ip link delete "$l" 2>/dev/null || true
  done
  # Remove only the rules of K3s. The rules of Docker and ufw go back unchanged.
  for t in iptables ip6tables; do $t-save | grep -v KUBE- | grep -v CNI- | grep -iv flannel | $t-restore || true; done
  [ ! -f "$STATE/gvisor.files" ] || (cd /usr/local/bin && xargs -r rm -f -- < "$STATE/gvisor.files")
  rmdir /usr/local/bin/gvisor-bin 2>/dev/null || true
  for l in kubectl crictl; do [ "$(readlink "$BIN/$l" 2>/dev/null)" != k3s ] || rm -f "${BIN:?}/${l:?}"; done
  # The audit log is evidence. It moves to the results.
  [ ! -d $AUDIT_DIR ] || mv $AUDIT_DIR "$OUT/audit-$(date -u +%Y%m%dT%H%M%SZ)"
  rm -rf /etc/rancher/k3s /run/k3s /run/flannel /var/lib/rancher/k3s /var/lib/kubelet /var/lib/cni \
    /etc/systemd/system/k3s.service /usr/local/bin/k3s /etc/containerd/runsc.toml /run/containerd/runsc /var/lib/campaign-node
  systemctl daemon-reload
  echo "PASS down"
}

install_k3s() {
  local url bin air stamp archive=k3s-airgap-images-amd64.tar.zst
  if [ "$MODE" = 1.36 ]; then
    bin=$(pin "$ACQ/file-map.json" k3s); air=$(pin "$ACQ/file-map.json" k3s-airgap)
  else
    # deploy/pins.json:34 has the URL of the binary only. The archive of images is a file of the same release.
    # If a download does not agree with its pin, delete $STATE/dl and start again.
    url=$(pin "$PINS" k3s binary_url); bin=$STATE/dl/k3s; air=$STATE/dl/$archive; mkdir -p "$STATE/dl"
    fetch "$url" "$bin"; fetch "${url%/k3s}/$archive" "$air"
  fi
  install_k3s_files "$bin" "$air"
  mkdir -p $K3S_ETC; install -d -m 0700 $AUDIT_DIR
  # harness addition: the repository has no audit policy. The audit log gives the UID of each Sandbox.
  # A created object has its UID only in the response, so Sandboxes use RequestResponse. Pods and Secrets use Metadata.
  cat > $K3S_ETC/audit-policy.yaml <<'EOF'
apiVersion: audit.k8s.io/v1
kind: Policy
omitStages: [RequestReceived]
rules:
- level: RequestResponse
  resources: [{group: agents.x-k8s.io}]
- level: Metadata
  resources: [{group: "", resources: [pods, secrets]}]
- level: None
EOF
  # The network policy controller of K3s stays on, because scripts/render_runtime.py:74-89 renders NetworkPolicy objects.
  cat > $K3S_ETC/config.yaml <<EOF
disable: [${K3S_DISABLE:-traefik,servicelb}]   # deploy/pins.json: acquisition of k3s
secrets-encryption: true
cluster-cidr: 10.42.0.0/16                     # this line and the next 3 are the K3s defaults
service-cidr: 10.43.0.0/16
cluster-dns: 10.43.0.10
cluster-domain: cluster.local
node-label: [${NODE_LABELS:-}]
kube-apiserver-arg:
- service-account-issuer=https://kubernetes.default.svc.cluster.local
- api-audiences=https://kubernetes.default.svc.cluster.local
- audit-policy-file=$K3S_ETC/audit-policy.yaml                          # harness addition: this line and the next 3
- audit-log-path=$AUDIT_DIR/audit.log
- audit-log-maxsize=100
- audit-log-maxbackup=5
EOF
  if [ "${RAMP_SERVER_TAINT:-0}" = 1 ]; then
    # The nodes of the ramp talk over the private network. The host firewall must permit it, for example from 10.0.0.0/8.
    local nip=${RAMP_NODE_IP:?set RAMP_NODE_IP to the private address of the server} dev
    dev=$(ip -4 -o addr show | awk -v a="$nip/" 'index($4, a) == 1 {print $2}')
    [ -n "$dev" ] || die "no interface has the address $nip"
    printf '%s\n' "node-ip: $nip" "flannel-iface: $dev" >> $K3S_ETC/config.yaml
  fi
  write_k3s_unit server
  # K3s starts again only when one of its inputs changed.
  stamp=$(sha256sum $BIN/k3s $BIN/runsc $UNIT $K3S_ETC/config.yaml $K3S_ETC/audit-policy.yaml /etc/containerd/runsc.toml \
    $K3S_DATA/agent/etc/containerd/config-v3.toml.tmpl | sha256sum)
  if ! systemctl is-active -q k3s || [ "$(cat "$STATE/stamp" 2>/dev/null)" != "$stamp" ]; then
    systemctl daemon-reload; systemctl enable k3s > /dev/null 2>&1
    timeout 900 systemctl restart k3s ||
      { journalctl -u k3s -n 80 --no-pager > "$OUT/k3s-journal.txt"; die "K3s did not start. Read $OUT/k3s-journal.txt"; }
    echo "$stamp" > "$STATE/stamp"
  fi
  for _ in $(seq 60); do [ -z "$(k get node -o name 2>/dev/null)" ] || break; sleep 2; done
}

# probe NAME [RUNTIMECLASS]: a pod from the runner image, which has /usr/local/bin/python3 (deploy/source.Dockerfile:23-29).
# kubectl reads a document that starts with "{" as JSON, so the pod is JSON.
probe() {
  local class="" placement=""
  [ -z "${2:-}" ] || class="\"runtimeClassName\": \"$2\", "
  if [ "${RAMP_SERVER_TAINT:-0}" = 1 ]; then
    placement='"nodeSelector": {"node-role.kubernetes.io/control-plane": "true"},
    "tolerations": [{"key": "ramp", "operator": "Equal", "value": "server", "effect": "NoSchedule"}],'
  fi
  k delete pod "$1" --ignore-not-found > /dev/null
  k apply -f - > /dev/null <<EOF
{"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "$1", "namespace": "default"}, "spec": {$class$placement"restartPolicy": "Never",
  "automountServiceAccountToken": false, "terminationGracePeriodSeconds": 1, "containers": [{"name": "probe", "image": "$RUNNER",
  "imagePullPolicy": "IfNotPresent", "command": ["/usr/local/bin/python3", "-c",
  "import os,time;print(open('/proc/version').read(),flush=True);os.system('dmesg');time.sleep(900)"]}]}}
EOF
}
cid() { k get pod "$1" -o jsonpath='{.status.containerStatuses[0].containerID}' | sed 's|^containerd://||'; }

case $MODE in
  down) down; exit 0 ;;
  1.36) PINS=$SRC/deploy/ha-alpha/pins.json ;;
  1.37) PINS=$SRC/deploy/pins.json ;;
  *) die "usage: node.sh 1.36|1.37|down" ;;
esac
COMMON=$SRC/deploy/pins.json   # gVisor and Agent Sandbox. The two pin files agree on these pins.
[ ! -f "$STATE/version" ] || [ "$(cat "$STATE/version")" = "$MODE" ] || die "K3s $(cat "$STATE/version") is installed. Run node.sh down first"
echo "$MODE" > "$STATE/version"

echo "== 1. gVisor $(pin "$COMMON" gvisor version)"; install_gvisor
echo "== 2. K3s $(pin "$PINS" k3s version)"; install_k3s
echo "== 3. RuntimeClass and Agent Sandbox $(pin "$COMMON" agent_sandbox version)"
# The product accepts only the RuntimeClass gvisor (internal/runtime/kubernetes/client.go:162).
# scripts/render_runtime.py:37 renders the same object: name gvisor, handler runsc (deploy/config-v3.toml.tmpl:2).
k apply -f - <<< '{"apiVersion": "node.k8s.io/v1", "kind": "RuntimeClass", "metadata": {"name": "gvisor"}, "handler": "runsc"}'
# pin_controller.py SOURCE OUTPUT: it compares SOURCE with deploy/pins.json:22 and replaces the tag v1.0.8 with the digest of
# deploy/pins.json:23. It refuses an OUTPUT that exists (scripts/pin_controller.py:10), so the old file goes first.
# The node has internet access, so containerd pulls the controller by that digest from registry.k8s.io.
# That is simpler than an import of the oci-manifest and oci-blob files, and the digest gives the same bytes.
rm -f "${STATE:?}/sandbox-pinned.yaml"
python3 "$SRC/scripts/pin_controller.py" "$(pin "$ACQ/file-map.json" agent-sandbox-manifest)" "$STATE/sandbox-pinned.yaml" |
  tee "$OUT/pin-controller.json"
# harness choice: a server-side apply, because a large CRD can pass the annotation limit of a client-side apply.
k apply --server-side --force-conflicts -f "$STATE/sandbox-pinned.yaml" > "$OUT/sandbox-apply.log"

echo "== 4. product images"
: > "$OUT/image-refs.txt"
for n in control runner; do load_image "$n" "$OUT/image-refs.txt"; done
# APPS="lab-step ..." also imports application images. Their references go to app-refs.txt.
: > "$OUT/app-refs.txt"
for n in ${APPS:-}; do load_image "$n" "$OUT/app-refs.txt"; done
echo "Image references for the product configuration:"; cat "$OUT/image-refs.txt"
$BIN/k3s crictl images --digests | grep -E '^IMAGE|runtime\.local' | tee "$OUT/crictl-images.txt"
RUNNER=$(grep '^runtime.local/runner@' "$OUT/image-refs.txt")

echo "== 5. preflight witnesses"
GV=$(pin "$COMMON" gvisor version); KV=$(pin "$PINS" k3s version)
check "runsc --version shows the pinned release $GV" bash -c '"$1" --version | grep -F "$2"' _ $BIN/runsc "$GV"
check "node Ready" k wait --for=condition=Ready node --all --timeout=300s
check "containerd configuration has the runsc handler" grep -q 'runtimes\.runsc\]' $K3S_DATA/agent/etc/containerd/config.toml
# The namespace and the name of the controller come from the Agent Sandbox manifest.
check "Agent Sandbox controller Available" k -n agent-sandbox-system wait --for=condition=Available \
  deploy/agent-sandbox-controller --timeout=300s
check "2 image references have the form NAME@sha256:DIGEST" bash -c \
  '[ "$(grep -Ec "^[a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64}$" "$1")" = 2 ]' _ "$OUT/image-refs.txt"
probe preflight-gvisor gvisor; probe preflight-runc
for p in gvisor runc; do check "pod preflight-$p Ready" k wait --for=condition=Ready "pod/preflight-$p" --timeout=180s; done
sleep 3
for p in gvisor runc; do k logs "preflight-$p" > "$OUT/preflight-$p.log" 2>&1 || true; done
$BIN/runsc --root $RUNSC_ROOT list > "$OUT/runsc-list.txt" 2>&1 || true
G=$(cid preflight-gvisor || true); R=$(cid preflight-runc || true)
# gVisor writes "Starting gVisor..." to dmesg, and its /proc/version has the suffix "-gvisor". Older releases show "Linux version 4.4.0".
check "gVisor kernel signature in the gVisor pod" grep -Eq 'gVisor|^Linux version 4\.4\.0 ' "$OUT/preflight-gvisor.log"
check "host kernel $(uname -r) in the control pod" grep -qF "Linux version $(uname -r)" "$OUT/preflight-runc.log"
check "container ${G:-none} of the gVisor pod is in runsc list" grep -qF "${G:-none}" "$OUT/runsc-list.txt"
check "container ${R:-none} of the control pod is not in runsc list" bash -c \
  '[ -n "$1" ] && ! grep -qF "$1" "$2"' _ "$R" "$OUT/runsc-list.txt"
check "audit log has the calls for the gVisor pod" grep -q '"name":"preflight-gvisor"' $AUDIT_DIR/audit.log
# Observation only: deploy/runsc.toml sets no systemd-cgroup, and K3s uses the systemd cgroup driver.
for p in $(pgrep -f "runsc-sandbox.*$RUNSC_BASE" || true); do echo "$p $(tr '\n' ' ' < "/proc/$p/cgroup")"; done > "$OUT/runsc-cgroups.txt"
{ date -u +%FT%TZ; uname -srm; $BIN/k3s --version; $BIN/k3s crictl version
  for b in containerd runc; do $K3S_DATA/data/current/bin/$b --version; done
  $BIN/runsc --version; k get node -o wide
  echo "pins: k3s $KV, containerd $(pin "$PINS" k3s containerd), runc $(pin "$PINS" k3s runc), gvisor $GV"
} > "$OUT/node-versions.txt" 2>&1 || true
check "k3s version is the pin $KV" grep -qF "k3s version $KV" "$OUT/node-versions.txt"
k delete pod preflight-gvisor preflight-runc --ignore-not-found --wait=false > /dev/null
echo "Audit log: $AUDIT_DIR/audit.log. Image references: $OUT/image-refs.txt. Versions: $OUT/node-versions.txt."
[ "$FAILS" = 0 ] || die "$FAILS witness(es) failed. Read $OUT/checks.log"
if [ "${RAMP_SERVER_TAINT:-0}" = 1 ]; then
  # Let K3s add-ons and the Agent Sandbox controller start before closing the server to sandbox scheduling.
  server=$(k get node -l node-role.kubernetes.io/control-plane=true -o name)
  [[ $server == node/* && $server != *$'\n'* ]] || die "the ramp requires one K3s server"
  join_token=$K3S_DATA/server/agent-token
  [ -s "$join_token" ] || die "K3s agent join token is missing at $join_token"
  k taint nodes "${server#node/}" ramp=server:NoSchedule --overwrite
  echo "Agent join token file $join_token"
fi
echo "PASS node.sh $MODE"
