#!/bin/bash
# plane.sh up|down|token ORG [AUDIENCE]
# The orchestrator runs as five Deployments with TLS and OIDC on the K3s node of campaign/node.sh 1.37.
# Postgres and Temporal come from scripts/render_smoke_services.py and run in the same cluster.
# Run it as root from the clone. Before `up`: `build.sh $ACQ control`, then `node.sh 1.37` (it imports the archive and
# writes $REFS), and a bin/orchestrator of the same commit.
# The node gets the Postgres and Temporal images from docker.io by digest (deploy/pins.json:60-62).
# `up` prints PASS and FAIL lines. Results: $OUT. Secrets: .work/plane (owner only). `down` removes them.
# `token ORG [AUDIENCE]` prints a token for 1 hour. A scenario client reads .work/plane/env.
# Each Job runs as rendered: JOB_WAIT=0 and JOB_RETRIES=0 are the defaults. $OUT/jobs.jsonl gets one line for each Job try.
# JOB_WAIT=3 JOB_RETRIES=3 helps an older product that does not repeat a refused first connection.
# MISSION=FILE adds the pools, the model gateways and the egress of a mission file to the plane. The file has a credential.
set -euo pipefail; umask 077
SRC=$(cd "$(dirname "$0")/.." && pwd); cd "$SRC"
OUT=${OUT:-/root/results/plane}; W=$SRC/.work/plane; REFS=${REFS:-/root/results/node/image-refs.txt}; IMG=${IMG:-/bounded-output}
NS=runtime; WORK=workloads   # The audit user of the connector stays system:serviceaccount:runtime:execution.
TENANTS=tenants              # Each organization has a ServiceAccount here.
ROLES="api workflow control execution maintenance"    # scripts/render_runtime.py:45
ISSUER=https://kubernetes.default.svc.cluster.local   # campaign/node.sh:123. go-oidc needs the same text (internal/httpapi/oidc.go:53).
AUD=orchestrator-api   # harness choice: the name in internal/httpapi/oidc_test.go:59. The API server signs each audience that a caller requests.
API_IP=10.43.0.43; PG_IP=10.43.0.54   # harness choice: fixed addresses in service-cidr (campaign/node.sh:118), so the certificates have them.
T=/etc/temporal/harness               # harness choice: the mount path of the Temporal files.
DROPIN=/etc/rancher/k3s/config.yaml.d/plane.yaml
JOB_WAIT=${JOB_WAIT:-0}         # seconds of the init container `wait` in each Job. 0: no init container, the Job runs as rendered.
JOB_RETRIES=${JOB_RETRIES:-0}   # new tries of the Job temporal-namespace after its first try. 0: one try, as rendered.
MISSION=${MISSION:-}            # a mission file, for example of `campaign/ramp.py input`. Empty: a plane with no model gateway.

die() { echo "FAIL $*"; exit 1; }
k() { /usr/local/bin/k3s kubectl "$@"; }
FAILS=0
check() {  # check NAME COMMAND...: one witness with a PASS or FAIL line (campaign/node.sh:36)
  local name=$1; shift
  if "$@" >> "$OUT/checks.log" 2>&1; then echo "PASS $name"; else echo "FAIL $name"; FAILS=$((FAILS + 1)); fi
}
logs() {
  local p
  for p in $(k -n $NS get pods -o name); do k -n $NS logs "$p" --all-containers --tail=80 > "$OUT/${p#pod/}.log" 2>&1 || true; done
  k -n $NS get pods,jobs -o wide > "$OUT/objects.txt" 2>&1 || true
  echo "Job pods of this up (JOB_WAIT=$JOB_WAIT, JOB_RETRIES=$JOB_RETRIES):"; grep -F "$UP_AT" "$OUT/jobs.jsonl" || true
}
gate() { [ "$FAILS" = 0 ] || { logs; die "$1. Read $OUT/checks.log and the pod logs in $OUT"; }; }   # gate TEXT: stop after a failed stage
retry() { local n=$1; shift; for _ in $(seq "$n"); do "$@" > /dev/null 2>&1 && return 0; sleep 2; done; return 1; }   # retry COUNT COMMAND...
token() { k -n $TENANTS create token "$1" --audience "${2:-$AUD}" --duration "${3:-1h}"; }   # the subject is system:serviceaccount:tenants:ORG
leaf() {  # leaf NAME SAN: a P-256 key pair with a certificate of the harness CA. `x509 -req` adds only the extensions of -extfile.
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -config "$W/ca.cnf" -subj "/CN=$1" \
    -keyout "$W/$1.key" -out "$W/$1.csr" 2>> "$OUT/openssl.log"
  openssl x509 -req -in "$W/$1.csr" -CA "$W/ca.crt" -CAkey "$W/ca.key" -CAcreateserial -days 30 -out "$W/$1.crt" \
    -extfile <(echo "subjectAltName=$2") 2>> "$OUT/openssl.log"
}
job() {  # job NAME: wait for the end of a Job. Each Job of the smoke services has one try and 120 seconds (scripts/render_smoke_services.py:25).
  local c
  for _ in $(seq 60); do
    c=$(k -n $NS get job "$1" -o jsonpath='{.status.conditions[?(@.status=="True")].type}')
    case " $c " in *" Complete "*) return 0 ;; *" Failed "*) break ;; esac
    sleep 3
  done
  k -n $NS logs "job/$1" --tail=30; return 1
}
job_record() {  # job_record NAME TRY: the count of pods of the Job and the result of its first pod, as one more line in $OUT/jobs.jsonl
  k -n $NS get pods -l "batch.kubernetes.io/job-name=$1" -o json | python3 campaign/v2/node/job_pods.py "$UP_AT" "$1" "$2" "$JOB_WAIT" 2>> "$OUT/checks.log" >> "$OUT/jobs.jsonl" ||
    echo "NOTE no pod record for try $2 of the Job $1"
  { echo "== up $UP_AT, try $2, JOB_WAIT=$JOB_WAIT"; k -n $NS logs "job/$1" --all-containers --tail=-1 2>&1 || true; } >> "$OUT/job-$1.log"   # the complete log: it shows each call of the tool
}
pg_ssl() { [ "$(k -n $NS exec postgres-0 -- psql -U postgres -Atc 'show ssl' 2>&1)" = on ]; }
steady() { [ "$(k -n $NS get pods -l "app=$1" -o jsonpath='{.items[*].status.containerStatuses[*].restartCount} {.items[*].status.containerStatuses[*].ready}')" = "0 true" ]; }
code() { curl -sS -o /dev/null -w '%{http_code}' --max-time 10 --cacert "$W/ca.crt" "$@"; }
me() { curl -sS --max-time 10 --cacert "$W/ca.crt" -H "Authorization: Bearer $1" "https://$API_IP/v1/me" | grep -F "\"organization_id\":\"$2\""; }

# The probe does the two requests of go-oidc from a pod: no credentials, the CA of the cluster, RS256 keys only
# (internal/httpapi/oidc.go:39-53 and :67).
PROBE='import json,ssl,sys,urllib.request as u
c=ssl.create_default_context(cafile="/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
d=json.load(u.urlopen(sys.argv[1]+"/.well-known/openid-configuration",context=c,timeout=5))
keys=json.load(u.urlopen(d["jwks_uri"],context=c,timeout=5))["keys"]
print(d,[x["kty"] for x in keys])
assert d["issuer"]==sys.argv[1] and keys and all(x["kty"]=="RSA" for x in keys)'

generate() {  # The rendered objects in 6 stage files, and the files of each role in $W/operator/ROLE.
  W=$W NS=$NS WORK=$WORK TENANTS=$TENANTS T=$T CONTROL=$CONTROL RUNNER=$RUNNER ISSUER=$ISSUER AUD=$AUD API_IP=$API_IP PG_IP=$PG_IP JOB_WAIT=$JOB_WAIT MISSION=$MISSION \
    NODE_IP=$NODE_IP HOST_IP=$HOST_IP PG_PRODUCT=$PG_PRODUCT HEAD=$(git rev-parse HEAD) python3 - <<'PY'
import base64, json, os, subprocess, sys, time
from scripts.effective_options import from_argv
from scripts.materialize_config import materialize
E = os.environ; W, NS, WORK, TENANTS, T = E["W"], E["NS"], E["WORK"], E["TENANTS"], E["T"]
ROLES = ["api", "workflow", "control", "execution", "maintenance"]
def text(name): return open(f"{W}/{name}").read()
def b64(name): return base64.b64encode(text(name).encode()).decode()
def run(*argv): return subprocess.run(argv, check=True, stdout=subprocess.PIPE, text=True).stdout
def save(name, value):
    with open(f"{W}/{name}.json", "w") as out: json.dump(value, out, indent=1)
def find(items, kind, name): return next(i for i in items if i["kind"] == kind and i["metadata"]["name"] == name)
def pod(item): return item["spec"]["template"]["spec"]
# The mission file: more pools, model gateways with their credential, the addresses of the model provider, a larger quota.
M = json.load(open(E["MISSION"])) if E["MISSION"] else {"pools": [], "gateways": [], "egress": [], "hosts": [], "quota": {}}
ORGS = ["org-" + name for name in ("abcdefgh" if M.get("organizations") == 8 else "ab")]

# 1. Input of scripts/render_runtime.py. Required keys: line 6. The role `workflow` needs a Secret name with protected_bootstrap (:51-52).
# The renderer permits egress only to the CIDR and port pairs of network_allowlist (:78-88). The policy controller of K3s sees a
# service address after the DNAT, so each list has the pod range and the service range of campaign/node.sh:89-90.
def flows(*ports):
    return [{"cidr": c, "port": p, "protocol": t} for c in ("10.42.0.0/16", "10.43.0.0/16")
            for p, t in [(53, "UDP"), (53, "TCP"), *((p, "TCP") for p in ports)]]
kube = [{"cidr": E["NODE_IP"] + "/32", "port": 6443}, {"cidr": "10.43.0.1/32", "port": 443}]   # the API server: issuer and connector
save("input", {
    "mode": "disposable-smoke", "admission": "disposable-smoke", "namespace": NS, "workload_namespace": WORK,
    "api_image": E["CONTROL"], "runner_image": E["RUNNER"], "oidc_issuer": E["ISSUER"], "oidc_audience": E["AUD"],
    "temporal_address": f"temporal.{NS}.svc:7233", "temporal_namespace": "default", "cell": "local", "gateway_url": "", "gateways": [],
    "runtime_class": "gvisor", "architecture": "amd64", "recovery": "none", "max_workloads": 4,
    "operator_secret_names": {r: "operator-" + r for r in ROLES}, "object_store_configured": False, "retention_configured": True,
    # Without protected_bootstrap no worker gets --temporal-config (:60-62), and a worker then accepts only a loopback Temporal
    # (cmd/orchestrator/temporal_config.go:17-21).
    "protected_bootstrap": True,
    "network_allowlist": {"api": flows(5432) + kube, "workflow": flows(7233), "control": flows(5432, 7233),
                          "execution": flows(5432, 7233) + kube + M["egress"], "maintenance": flows(5432, 7233) + kube + M["egress"]},
    "api_client_cidrs": [E["HOST_IP"] + "/32"]})   # the host and the kubelet call the API from the address of cni0
run(sys.executable, "scripts/render_runtime.py", f"{W}/input.json", "--output", f"{W}/rendered.json", "--authorized-disposable-smoke")
prod = json.load(open(f"{W}/rendered.json"))["items"]
smoke = json.loads(run(sys.executable, "scripts/render_smoke_services.py", NS, E["CONTROL"]))["items"]
# Mission only. Only the two roles with the model credential reach the model provider. The name resolves to the
# permitted addresses, and TLS still verifies the name. The renderer permits at most 4 workloads
# (scripts/render_runtime.py:13 and :70). One trial of the mission has more sandboxes than that at one time.
for role in ("execution", "maintenance"):
    if M["hosts"]: pod(find(prod, "Deployment", role))["hostAliases"] = M["hosts"]
find(prod, "ResourceQuota", "tiny-workloads")["spec"]["hard"].update(M["quota"])

# 2. Harness patches. Each one has its reason.
# The product has no field for the CA of the issuer: go-oidc uses the default transport (internal/httpapi/oidc.go:39-50,
# cmd/orchestrator/main.go:235). Go reads SSL_CERT_FILE. The api pod has no ServiceAccount files (scripts/render_runtime.py:67).
pod(find(prod, "Deployment", "api"))["containers"][0]["env"].append({"name": "SSL_CERT_FILE", "value": "/operator/oidc-ca.crt"})
find(prod, "Service", "api")["spec"]["clusterIP"] = E["API_IP"]
find(smoke, "Service", "postgres")["spec"]["clusterIP"] = E["PG_IP"]
# The smoke policies do not name `control` and `maintenance` (scripts/render_smoke_services.py:32-33). The two roles open the
# database and Temporal (cmd/orchestrator/worker_roles.go:52-78).
for name in ("database-clients", "temporal-clients"):
    find(smoke, "NetworkPolicy", name)["spec"]["ingress"][0]["from"][0]["podSelector"]["matchExpressions"][0]["values"] += ["control", "maintenance"]
# The smoke Temporal has no TLS, and the product accepts only TLS with a client certificate. The server and the CLI Job get the files
# of the Secret temporal-files. The variable names are those of the Temporal CLI.
cli = {"TEMPORAL_TLS": "true", "TEMPORAL_TLS_SERVER_CA_CERT_PATH": T + "/ca.crt", "TEMPORAL_TLS_CLIENT_CERT_PATH": T + "/client.crt",
       "TEMPORAL_TLS_CLIENT_KEY_PATH": T + "/client.key"}
for kind, name, env in (("Deployment", "temporal", [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}]),
                        ("Job", "temporal-namespace", [{"name": n, "value": v} for n, v in cli.items()])):
    spec = pod(find(smoke, kind, name)); c = spec["containers"][0]
    spec["volumes"] = [{"name": "harness", "secret": {"secretName": "temporal-files"}}]
    c["volumeMounts"] = [{"name": "harness", "mountPath": T, "readOnly": True}]; c["env"] = c.get("env", []) + env
if E.get("RAMP_SERVER_TAINT") == "1":
    # The roles and database/Temporal bootstrap use images staged on the server.
    plane_pods = [find(prod, "Deployment", role) for role in ROLES]
    plane_pods += [find(smoke, "StatefulSet", "postgres"), find(smoke, "Deployment", "temporal")]
    plane_pods += [item for item in smoke if item["kind"] == "Job"]
    for item in plane_pods:
        spec = pod(item)
        spec.setdefault("nodeSelector", {})["node-role.kubernetes.io/control-plane"] = "true"
        spec.setdefault("tolerations", []).append({"key": "ramp", "operator": "Equal", "value": "server", "effect": "NoSchedule"})
# K3s as the issuer: a caller without credentials reads the issuer document and the keys.
rbac = "rbac.authorization.k8s.io"
extra = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": TENANTS}},
         *({"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": o, "namespace": TENANTS}} for o in ORGS),
         {"apiVersion": rbac + "/v1", "kind": "ClusterRoleBinding", "metadata": {"name": "plane-issuer-discovery"},
          "roleRef": {"apiGroup": rbac, "kind": "ClusterRole", "name": "system:service-account-issuer-discovery"},
          "subjects": [{"apiGroup": rbac, "kind": "Group", "name": "system:unauthenticated"}]}]

# 3. Stage files. Each Job has one try, so its service must be ready first.
def stage(name, items): save(name, {"apiVersion": "v1", "kind": "List", "items": items})
jobs = [i for i in smoke if i["kind"] == "Job" and i["metadata"]["name"] != "temporal-namespace"]
# The network policy controller of K3s refuses the first connection of a new pod for about 0.1 s.
# Each Job connects one time at its start. An init container can give the controller some seconds.
# The product now tries a refused first connection again, so the default JOB_WAIT=0 adds nothing: each Job runs as rendered.
if int(E["JOB_WAIT"]):
    wait = {"name": "wait", "image": pod(find(smoke, "StatefulSet", "postgres"))["containers"][0]["image"],
            "command": ["sleep", E["JOB_WAIT"]], "resources": {"limits": {"cpu": "100m", "memory": "32Mi"}}}
    for i in smoke:
        if i["kind"] == "Job": pod(i)["initContainers"] = [wait]
stage("1-base", [i for i in prod if i["kind"] != "Deployment"] + [i for i in smoke if i["kind"] in ("Service", "NetworkPolicy")] + extra)
stage("2-postgres", [find(smoke, "StatefulSet", "postgres")]); stage("3-schema", jobs)
stage("4-temporal", [find(smoke, "Deployment", "temporal")]); stage("5-namespace", [find(smoke, "Job", "temporal-namespace")])
stage("6-roles", [i for i in prod if i["kind"] == "Deployment"])
with open(f"{W}/pull.txt", "w") as out:   # the images of the smoke services (deploy/pins.json:60-62)
    out.write("".join(sorted({c["image"] + "\n" for i in smoke if "template" in i["spec"] for c in pod(i)["containers"]} - {E["CONTROL"] + "\n"})))

# 4. Runtime configuration, with the in-cluster endpoint and token file
# (internal/runtime/kubernetes/client.go:150-152).
# Scenario clients find the pools by these pool ids.
def pool(pool_id, **profile):
    return {"pool_id": pool_id, "pool_revision": "r1", "profile_revision": "amd64-gvisor-none-v1", "image": E["RUNNER"],
            "provider_binding": "0" * 64, "admission": "disposable-smoke", "settlement_mode": "reserved_maximum_estimate",
            "qualification": "contract-tested-unqualified", "financial_mode": "estimated", "cpu_millis": 100,
            "memory_bytes": 67108864, "output_bytes": 131072, "maximum_exposure": {"Tokens": 0, "Micros": 10}, **profile}
pools = [pool("t4a-p1", progress_version=1, provisioning_seconds=60, deadline_seconds=15),   # no OCI pool on progress 0: the kernel refuses its steps
         pool("t4a-m128", progress_version=1, provisioning_seconds=60, deadline_seconds=15, memory_bytes=134217728)]   # 128 MiB
kubernetes = {"Endpoint": "https://kubernetes.default.svc", "Namespace": WORK,
              "TokenFile": "/var/run/secrets/kubernetes.io/serviceaccount/token", "CA": b64("k3s-ca.crt"),
              "RunnerCA": b64("runner-ca.crt"), "RunnerCAKey": b64("runner-ca.key"), "RuntimeClass": "gvisor", "Architecture": "amd64",
              "Isolation": "gvisor", "Recovery": "none", "Argv": ["/usr/local/bin/python3", "-I", "-B", "/app/smoke_program.py"]}
master = base64.b64encode(os.urandom(32)).decode()
argv = {p["pool_id"]: p.pop("argv") for p in M["pools"]}   # a mission pool starts the entry point of its role
pools += [pool(**p) for p in M["pools"]]
def gateway(g, catalog):  # the catalog form of a model gateway has no credential (cmd/orchestrator/model_config.go:31-34)
    return {**g, "OpenRouter": {f: v for f, v in g["OpenRouter"].items() if not (catalog and f == "Credential")}}
def runtime(catalog):  # The API gets the catalog form without credentials (cmd/orchestrator/runtime_config.go:109-114 and :133-136).
    block = {f: v for f, v in kubernetes.items() if not (catalog and f in ("TokenFile", "RunnerCAKey"))}
    doc = {"Version": 1, "CatalogOnly": catalog, "Mode": "disposable-smoke", "Gateways": [gateway(g, catalog) for g in M["gateways"]],
           "Pools": [{"Pool": p, "Organizations": ORGS, "Kubernetes": {**block, "Argv": argv.get(p["pool_id"], block["Argv"])}} for p in pools]}
    if "artifact_limits" in M: doc["ArtifactLimits"] = M["artifact_limits"]
    if M.get("physical"): doc["PhysicalLimits"] = M["physical"]   # each role gets the same limits: a different value is a conflict
    return doc if catalog else {**doc, "MasterKey": master}
save("bindings", runtime(False))
binding = {r["pool_id"]: r["provider_binding"]
           for r in json.loads(run("bin/orchestrator", "runtime-bindings", "--runtime-config", f"{W}/bindings.json"))}
for p in pools: p["provider_binding"] = binding[p["pool_id"]]
print("provider bindings:", binding)

# 5. Files of each role. A role with --deployment-config accepts only this database URL form, the same bytes in the file
# database-url and in the environment, and the exact parsed options (cmd/orchestrator/deployment_config.go:76-91,
# cmd/orchestrator/main.go:121-138, cmd/orchestrator/effective_options.go:36-75).
sql = {"postgres-ca.crt": text("ca.crt"), "database-url":
       f"postgres://product:{E['PG_PRODUCT']}@postgres.{NS}.svc:5432/product?sslmode=verify-full&sslrootcert=/operator/postgres-ca.crt"}
common = {"recovery.json": {"activation": {"deployment": "t4b-plane", "epoch": 1, "namespace": "", "evidence": []},
                            "expected_epoch": 1, "mode": "new", "actor": "campaign-operator", "reason": "test harness"}}
# cmd/orchestrator/temporal_config.go:32-49: three PEM values as base64, and the server name.
temporal = {"temporal.json": {"ServerName": f"temporal.{NS}.svc", "CA": b64("ca.crt"), "Certificate": b64("client.crt"), "Key": b64("client.key")}}
# The token subject selects the organization and the role. The product ignores each other claim (internal/httpapi/oidc.go:59 and :87-91).
subjects = {f"system:serviceaccount:{TENANTS}:{o}": {"OrganizationID": o, "Role": "admin"} for o in ORGS}
files = {"api": {**common, **sql, "runtime.json": runtime(True), "tls.crt": text("api.crt"), "tls.key": text("api.key"),
                 "subjects.json": subjects, "oidc-ca.crt": text("k3s-ca.crt")},
         "workflow": {**common, **temporal}, "control": {**common, **temporal, **sql}}
files["execution"] = files["maintenance"] = {**files["control"], "runtime.json": runtime(False)}
for role in ROLES:  # the options come from the rendered arguments, as in scripts/effective_options.py:16
    files[role] = {**files[role], "effective-options.json": from_argv(pod(find(prod, "Deployment", role))["containers"][0]["args"])}
# materialize() writes each file with mode 0600 and the record deployment.json with the file hashes (scripts/materialize_config.py:23-34).
materialize(files, {}, f"{W}/operator", E["HEAD"], E["HEAD"], "campaign-t4b", int(time.time()) + 30 * 86400)
PY
}

up() {
  [ -x bin/orchestrator ] || die "bin/orchestrator is absent. Build it from this commit first"
  [ -z "$(k get ns $NS $WORK -o name --ignore-not-found)" ] || die "The namespace $NS or $WORK exists. Run plane.sh down first"
  CONTROL=$(grep '^runtime.local/control@sha256:' "$REFS") && RUNNER=$(grep '^runtime.local/runner@sha256:' "$REFS") ||
    die "$REFS has no control and runner image. Run node.sh 1.37 first"
  built=$(tar -xOf "$IMG/control.tar" index.json 2> /dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["manifests"][0]["digest"])' 2> /dev/null || true)
  [ "$CONTROL" = "runtime.local/control@$built" ] || echo "NOTE $REFS and $IMG/control.tar have different digests. After a new build, run node.sh 1.37 again."
  rm -rf "${W:?}"; mkdir -p "$W"
  UP_AT=$(date -u +%Y%m%dT%H%M%SZ)   # the name of this bring-up in $OUT/jobs.jsonl. The file keeps the lines of each earlier bring-up.

  echo "== 1. K3s as the OIDC issuer"
  # go-oidc sends no credentials, and K3s starts the API server with anonymous-auth=false. The default jwks_uri has the
  # address of the node. `key+` adds the values to the list of config.yaml (campaign/node.sh:122-128).
  conf=$(printf '%s\n' 'kube-apiserver-arg+:' '- anonymous-auth=true' "- service-account-jwks-uri=$ISSUER/openid/v1/jwks")
  if [ "$(cat $DROPIN 2> /dev/null)" != "$conf" ]; then
    install -d -m 0755 "${DROPIN%/*}"; echo "$conf" > $DROPIN
    timeout 300 systemctl restart k3s || die "K3s did not start again. Read journalctl -u k3s"
  fi
  retry 60 k get --raw /readyz || die "The API server is not ready"
  k config view --raw -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d > "$W/k3s-ca.crt"
  NODE_IP=$(k get endpointslices kubernetes -o jsonpath='{.endpoints[0].addresses[0]}')
  HOST_IP=$(ip -4 -o addr show dev cni0 | awk '{sub("/.*", "", $4); print $4}')
  [ -n "$NODE_IP" ] && [ -n "$HOST_IP" ] || die "No address of the API server endpoint or of cni0"

  echo "== 2. keys and certificates"
  # One configuration for the two CAs. The runner CA is Ed25519 with a PKCS8 key (internal/runtime/kubernetes/client.go:180-190).
  # The harness CA signs the certificates of Postgres, Temporal, the Temporal client and the API.
  printf '%s\n' '[req]' 'distinguished_name = dn' 'x509_extensions = v3' 'prompt = no' '[dn]' 'CN = plane-harness-ca' \
    '[v3]' 'basicConstraints = critical,CA:TRUE' 'keyUsage = critical,keyCertSign' > "$W/ca.cnf"
  openssl genpkey -algorithm ed25519 -out "$W/runner-ca.key"
  openssl req -x509 -new -key "$W/runner-ca.key" -config "$W/ca.cnf" -subj /CN=plane-runner-ca -days 30 -out "$W/runner-ca.crt"
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 -out "$W/ca.key" 2>> "$OUT/openssl.log"
  openssl req -x509 -new -key "$W/ca.key" -config "$W/ca.cnf" -days 30 -out "$W/ca.crt"
  leaf postgres "DNS:postgres.$NS.svc,IP:$PG_IP"   # the pods use the name (verify-full), the host uses the address
  leaf temporal "DNS:temporal.$NS.svc"
  leaf client "DNS:plane-client"
  leaf api "DNS:api.$NS.svc,IP:$API_IP"
  PG_PRODUCT=$(openssl rand -hex 16); PG_TEMPORAL=$(openssl rand -hex 16)

  echo "== 3. rendered objects and role files"
  generate
  k apply -f "$W/1-base.json" > "$OUT/apply.log"
  k delete pod plane-probe --ignore-not-found > /dev/null
  k run plane-probe --image="$RUNNER" --image-pull-policy=IfNotPresent --restart=Never --command -- \
    /usr/local/bin/python3 -c "$PROBE" "$ISSUER" > /dev/null
  check "a pod reads the issuer document and RSA keys without credentials" \
    k wait --for=jsonpath='{.status.phase}'=Succeeded pod/plane-probe --timeout=90s
  k logs plane-probe > "$OUT/issuer-probe.log" 2>&1 || true; k delete pod plane-probe --wait=false > /dev/null
  gate "The API server is not a usable issuer for a pod (see $OUT/issuer-probe.log, and the arguments in journalctl -u k3s)"

  echo "== 4. Secrets"
  sec() { k -n $NS create secret generic "$@" > /dev/null; }
  # The image runs roles.sql one time as the superuser, then starts the final server. ALTER SYSTEM thus gives that server TLS
  # with no change to the rendered StatefulSet. fsGroup 999 lets the server read the key (scripts/render_smoke_services.py:20).
  cat > "$W/roles.sql" <<EOF
CREATE ROLE product LOGIN PASSWORD '$PG_PRODUCT';
CREATE ROLE temporal LOGIN PASSWORD '$PG_TEMPORAL';
CREATE DATABASE product OWNER product;
CREATE DATABASE temporal OWNER temporal;
CREATE DATABASE temporal_visibility OWNER temporal;
ALTER SYSTEM SET ssl = on;
ALTER SYSTEM SET ssl_cert_file = '/bootstrap/tls.crt';
ALTER SYSTEM SET ssl_key_file = '/bootstrap/tls.key';
EOF
  sec database-bootstrap --from-literal=postgres-password="$(openssl rand -hex 16)" --from-file=roles.sql="$W/roles.sql" \
    --from-file=tls.crt="$W/postgres.crt" --from-file=tls.key="$W/postgres.key"
  for s in temporal-migration visibility-migration; do   # the variables of temporal-sql-tool
    sec $s --from-literal=SQL_HOST=postgres.$NS.svc --from-literal=SQL_PORT=5432 --from-literal=SQL_USER=temporal \
      --from-literal=SQL_PASSWORD="$PG_TEMPORAL"
  done
  # The migration Job has no CA file and no --deployment-config, so it uses TLS without verification (scripts/render_smoke_services.py:28).
  sec product-migration --from-literal=database-url="postgres://product:$PG_PRODUCT@postgres.$NS.svc:5432/product?sslmode=require"
  # Temporal 1.32 reads one configuration file.
  # All 4 services run in one process. 4 connections for each service and store stay below the 100 of Postgres.
  SQL="pluginName: postgres12_pgx, connectAddr: \"postgres.$NS.svc:5432\", connectProtocol: tcp, user: temporal, password: \"$PG_TEMPORAL\", maxConns: 4, maxIdleConns: 4, maxConnLifetime: 1h, tls: {enabled: true, caFile: $T/ca.crt, enableHostVerification: true, serverName: postgres.$NS.svc}"
  TLS="server: {certFile: $T/tls.crt, keyFile: $T/tls.key, clientCaFiles: [$T/ca.crt], requireClientAuth: true}, client: {serverName: temporal.$NS.svc, rootCaFiles: [$T/ca.crt]}"
  cat > "$W/temporal.yaml" <<EOF
# enable-template
log: {stdout: true, level: info}
persistence:
  defaultStore: default
  visibilityStore: visibility
  numHistoryShards: 4
  datastores:
    default: {sql: {databaseName: temporal, $SQL}}
    visibility: {sql: {databaseName: temporal_visibility, $SQL}}
global:
  membership: {name: temporal, maxJoinDuration: 30s, broadcastAddress: {{ env "POD_IP" | quote }}}
  tls:
    frontend: {$TLS}
    internode: {$TLS}
services:
  frontend: {rpc: {grpcPort: 7233, httpPort: 7243, membershipPort: 6933, bindOnIP: "0.0.0.0"}}
  history: {rpc: {grpcPort: 7234, membershipPort: 6934, bindOnIP: "0.0.0.0"}}
  matching: {rpc: {grpcPort: 7235, membershipPort: 6935, bindOnIP: "0.0.0.0"}}
  worker: {rpc: {membershipPort: 6939, bindOnIP: "0.0.0.0"}}
clusterMetadata:
  enableGlobalNamespace: false
  failoverVersionIncrement: 10
  masterClusterName: active
  currentClusterName: active
  clusterInformation: {active: {enabled: true, initialFailoverVersion: 1, rpcName: temporal-frontend, rpcAddress: "127.0.0.1:7233", httpAddress: "127.0.0.1:7243"}}
dcRedirectionPolicy: {policy: noop}
archival: {status: disabled}
publicClient: {hostPort: "127.0.0.1:7233"}
EOF
  # The rendered Deployment reads the Secret temporal-server as environment (scripts/render_smoke_services.py:27).
  sec temporal-server --from-literal=TEMPORAL_SERVER_CONFIG_FILE_PATH=$T/config.yaml
  sec temporal-files --from-file=config.yaml="$W/temporal.yaml" --from-file=ca.crt="$W/ca.crt" --from-file=tls.crt="$W/temporal.crt" \
    --from-file=tls.key="$W/temporal.key" --from-file=client.crt="$W/client.crt" --from-file=client.key="$W/client.key"
  # The init container prepare-config copies each file of the Secret to /operator (cmd/orchestrator/roles.go:41-136).
  for r in $ROLES; do sec "operator-$r" --from-file="$W/operator/$r"; done

  echo "== 5. Postgres, schemas, recovery activation"
  while read -r i; do /usr/local/bin/k3s crictl pull "$i" > /dev/null < /dev/null || die "No pull of $i"; done < "$W/pull.txt"   # a pull must not use the 120 seconds of a Job
  k apply -f "$W/2-postgres.json" >> "$OUT/apply.log"
  retry 150 pg_ssl || true   # the server for roles.sql has ssl = off
  check "Postgres has ssl = on" pg_ssl
  gate "Postgres has no TLS"
  # A Service with no ready endpoint refuses each connection, and each schema Job has one try.
  # The two waits below are the stage order. They do not prevent a refused first connection: a new Job pod connects after them.
  k -n $NS wait --for=condition=Ready pod/postgres-0 --timeout=300s >> "$OUT/apply.log"
  retry 60 timeout 2 bash -c "</dev/tcp/$PG_IP/5432" || die "No TCP path to Postgres at $PG_IP"
  k apply -f "$W/3-schema.json" >> "$OUT/apply.log"
  for j in schema-temporal schema-visibility product-migrate; do check "Job $j Complete" job $j; job_record $j 1; done
  gate "A schema Job failed"
  # The smoke services have no step for the recovery activation, and each role needs it (cmd/orchestrator/recovery_config.go:31-37).
  # The host binary installs it through the service address, with verification.
  check "recovery activation installed" env \
    ORCHESTRATOR_DATABASE_URL="postgres://product:$PG_PRODUCT@$PG_IP:5432/product?sslmode=verify-full&sslrootcert=$W/ca.crt" \
    bin/orchestrator recovery-install --recovery-config "$W/operator/api/recovery.json"
  gate "No recovery activation"

  echo "== 6. Temporal"
  k apply -f "$W/4-temporal.json" >> "$OUT/apply.log"
  check "Deployment temporal Available" k -n $NS rollout status deploy/temporal --timeout=300s
  gate "Temporal did not start"
  # The frontend accepts TCP before it serves, and the Job has one try. JOB_RETRIES makes the Job again.
  for n in $(seq 0 "$JOB_RETRIES"); do
    [ "$n" = 0 ] || sleep 10
    k -n $NS delete job temporal-namespace --ignore-not-found > /dev/null; k apply -f "$W/5-namespace.json" >> "$OUT/apply.log"
    job temporal-namespace > /dev/null 2>&1 && ok=1 || ok=0
    job_record temporal-namespace $((n + 1))
    [ "$ok" = 0 ] || break
  done
  check "Job temporal-namespace Complete" job temporal-namespace
  gate "Temporal has no namespace default"

  echo "== 7. orchestrator roles"
  k apply -f "$W/6-roles.json" >> "$OUT/apply.log"
  for r in $ROLES; do check "Deployment $r Available" k -n $NS wait --for=condition=Available "deploy/$r" --timeout=180s; done
  sleep 20   # A role with a wrong configuration starts, stops and starts again. Available is true between two starts.
  for r in $ROLES; do check "Deployment $r has a ready pod with 0 restarts" steady "$r"; done

  echo "== 8. access witnesses"
  # /healthz and /readyz have no authentication (internal/httpapi/handler.go:167-178). The 401 witness thus uses /v1/me.
  A=$(token org-a); B=$(token org-b)
  check "/readyz through TLS with the token of org-a gives 200" [ "$(code -H "Authorization: Bearer $A" "https://$API_IP/readyz")" = 200 ]
  check "/v1/me with the token of org-a gives the organization org-a" me "$A" org-a
  check "/v1/me with the token of org-b gives the organization org-b" me "$B" org-b
  check "/v1/me without a token gives 401" [ "$(code "https://$API_IP/v1/me")" = 401 ]
  logs
  # Go and Python clients read SSL_CERT_FILE. The CLI needs --api "$PLANE_API" (cmd/orchestrator/main.go:98).
  printf '%s\n' "export PLANE_API=https://$API_IP SSL_CERT_FILE=$W/ca.crt" "export ORCHESTRATOR_TOKEN=$(token org-a "" 8h)" > "$W/env"
  echo "API: https://$API_IP with the CA $W/ca.crt. Tokens: plane.sh token ORG [AUDIENCE]. Client variables: $W/env."
  [ "$FAILS" = 0 ] || die "$FAILS witness(es) failed. Read $OUT/checks.log"
  echo "PASS plane.sh up"
}

down() {
  # End each run first. Only the worker removes the finalizer of a sandbox pod
  # (internal/runtime/kubernetes/client.go:28). If a pod keeps the finalizer, this script removes it.
  k delete ns $WORK --ignore-not-found --timeout=120s || {
    for p in $(k -n $WORK get pods -o name); do k -n $WORK patch "$p" --type=merge -p '{"metadata":{"finalizers":null}}'; done
    k delete ns $WORK --ignore-not-found --timeout=120s
  }
  k delete ns $NS $TENANTS --ignore-not-found --timeout=180s
  # The RuntimeClass gvisor stays. It is an object of campaign/node.sh.
  k delete validatingadmissionpolicybinding,validatingadmissionpolicy $WORK-runtime-boundary --ignore-not-found
  k delete clusterrolebinding plane-issuer-discovery --ignore-not-found
  k delete pod plane-probe --ignore-not-found
  rm -rf "${W:?}"
  if [ -f $DROPIN ]; then rm -f $DROPIN; timeout 300 systemctl restart k3s; retry 60 k get --raw /readyz; fi
  echo "PASS down"
}

case ${1:-} in
  up | down) mkdir -p "$OUT"; exec > >(tee -a "$OUT/plane.log") 2>&1; "$1" ;;
  token) [ $# -ge 2 ] || die "usage: plane.sh token ORG [AUDIENCE]"; token "$2" "${3:-}" ;;
  *) echo "usage: plane.sh up|down|token ORG [AUDIENCE]" >&2; exit 2 ;;
esac
