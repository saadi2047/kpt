#!/bin/bash
# kpt-setup.sh - Kafka PT setup / cleanup for perf-kafka
#   ./kpt-setup.sh check     read-only: brokers, disks, nodes, existing -pt topics
#   ./kpt-setup.sh pullsecret MUTATING: podman login to the CLIENT_IMAGE registry -> pull secret CLIENT_PULL_SECRET
#   ./kpt-setup.sh pod       MUTATING : create test client pod kpt-client
#   ./kpt-setup.sh topics    MUTATING : create <topic>-pt (3 partitions, RF 3, minISR 2)
#   ./kpt-setup.sh payload   copy-in  : build text payload files inside kpt-client
#   ./kpt-setup.sh status    read-only: client pod, -pt topics, kpt-* groups
#   ./kpt-setup.sh cleanup   MUTATING : delete -pt topics, kpt-* groups, client pod
KPT_SETUP_VERSION="2026-12-11.1"

DIR="$(cd "$(dirname "$0")" && pwd)"
[ -f "$DIR/kpt.conf" ] || { echo "ERROR: kpt.conf not found in $DIR"; exit 1; }
# shellcheck source=kpt.conf
. "$DIR/kpt.conf"
CSV="$DIR/topics.csv"
BRK_SEL="strimzi.io/cluster=${CLUSTER},strimzi.io/broker-role=true"

say()  { printf '%s\n' "$*"; }
die()  { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
ask()  { printf '%s [y/N]: ' "$1"; read -r a; [ "$a" = "y" ] || [ "$a" = "Y" ]; }
kx()   { oc exec -n "$NS" "$POD" -c client -- "$@"; }
pod_ok() { [ "$(oc get pod "$POD" -n "$NS" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Running" ]; }
need_pod() { pod_ok || die "client pod $POD is not Running - run: ./kpt-setup.sh pod"; }
topics() { grep -v '^#' "$CSV" | grep -v '^ *$' | cut -d, -f2; }
pt_list() { kx "$BIN/kafka-topics.sh" --bootstrap-server "$BOOT" --list 2>/dev/null | grep -- "${SUFFIX}\$"; }
kafka_nodes() { oc get pod -n "$NS" -l "$BRK_SEL" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort -u; }

[ -f "$CSV" ] || die "topics.csv not found in $DIR"

do_check() {
  say "== brokers =="
  oc get pod -n "$NS" -l "$BRK_SEL" -o wide
  say ""
  say "== broker disks =="
  for b in $(oc get pod -n "$NS" -l "$BRK_SEL" -o name); do
    say "-- ${b#pod/}"
    oc exec -n "$NS" "${b#pod/}" -c kafka -- df -h /var/lib/kafka/data-0 /var/lib/kafka/data-1 | tail -n +2
  done
  say ""
  say "== kafka nodes =="
  for n in $(kafka_nodes); do oc adm top node "$n" --no-headers; done
  say ""
  say "== topics.csv =="
  grep -v '^#' "$CSV" | awk -F, 'NF>=4 {n++; m+=$3; b+=$3*$4} END {printf "%d topics, base %d msg/s, %.2f MB/s\n", n, m, b/1024}'
  if pod_ok; then
    say ""
    say "== existing ${SUFFIX} topics: $(pt_list | wc -l) =="
  else
    say ""
    say "client pod $POD not running yet (next: ./kpt-setup.sh pod)"
  fi
}

do_pod() {
  CR="${CLIENT_CPU_REQUEST:-2}"; CL="${CLIENT_CPU_LIMIT:-12}"; MR="${CLIENT_MEM_REQUEST:-12Gi}"; ML="${CLIENT_MEM_LIMIT:-24Gi}"
  if pod_ok; then
    CUR_NODE=$(oc get pod "$POD" -n "$NS" -o jsonpath='{.spec.nodeName}')
    CUR_LIM=$(oc get pod "$POD" -n "$NS" -o jsonpath='{.spec.containers[0].resources.limits.cpu}/{.spec.containers[0].resources.limits.memory}')
    if { [ -z "${CLIENT_NODE:-}" ] || [ "$CUR_NODE" = "$CLIENT_NODE" ]; } && [ "$CUR_LIM" = "$CL/$ML" ]; then
      say "$POD already Running on $CUR_NODE (limit cpu/mem $CUR_LIM)"; return
    fi
    say "$POD is Running on $CUR_NODE with limit cpu/mem $CUR_LIM"
    say "kpt.conf wants: node ${CLIENT_NODE:-auto}, limit cpu/mem $CL/$ML"
    say "note: payload files in the pod are lost - run ./kpt-setup.sh payload after this"
    ask "MUTATING: delete $POD and create it again with the kpt.conf settings? (no test may be running)" || { say "cancelled"; return; }
    oc delete pod "$POD" -n "$NS" --wait=true || die "delete failed"
  fi
  if oc get pod "$POD" -n "$NS" >/dev/null 2>&1; then
    say "existing $POD is not Running:"
    oc get pod "$POD" -n "$NS" -o wide
    ask "MUTATING: delete it and create again?" || { say "cancelled"; return; }
    oc delete pod "$POD" -n "$NS" --wait=true || die "delete failed"
  fi
  IMG=$(oc get pod -n "$NS" -l "$BRK_SEL" -o jsonpath='{.items[0].spec.containers[?(@.name=="kafka")].image}')
  PSEC=$(oc get pod -n "$NS" -l "$BRK_SEL" -o jsonpath='{.items[0].spec.imagePullSecrets[*].name}')
  if [ -n "${CLIENT_PULL_SECRET:-}" ]; then
    oc get secret "$CLIENT_PULL_SECRET" -n "$NS" >/dev/null 2>&1 || die "pull secret $CLIENT_PULL_SECRET not found in $NS"
    PSEC="$PSEC $CLIENT_PULL_SECRET"
  fi
  [ -n "$IMG" ] || die "could not read broker image"
  IMGWHY="same image as the brokers"
  if [ -n "${CLIENT_IMAGE:-}" ]; then
    IMG="$CLIENT_IMAGE"
    IMGWHY="CLIENT_IMAGE from kpt.conf"
  fi
  KN=$(kafka_nodes)
  NODE="${CLIENT_NODE:-}"
  WHY="set by CLIENT_NODE in kpt.conf"
  if [ -z "$NODE" ] && [ -z "${CLIENT_IMAGE:-}" ]; then
    WHY="non-Kafka node that already has this image cached"
    # a non-Kafka node where a pod already runs the broker image (e.g. cruise-control) -> image is cached there
    NODE=$(oc get pod -n "$NS" -o jsonpath='{range .items[*]}{.spec.nodeName}{" "}{.spec.containers[*].image}{"\n"}{end}' \
           | awk -v img="$IMG" 'index($0, img) {print $1}' | sort -u | grep -v -x -F "$KN" | head -n 1)
  fi
  say "MUTATING (temporary test pod, live - not via GitLab):"
  say "  pod      : $POD in $NS"
  say "  image    : $IMG"
  say "             ($IMGWHY, imagePullPolicy IfNotPresent)"
  if [ -n "$NODE" ]; then
    say "  placement: pinned to $NODE ($WHY)"
  else
    say "  placement: any node WITHOUT label workload-type=kafka"
    [ -z "${CLIENT_IMAGE:-}" ] && say "  WARNING  : no non-Kafka node found with this image cached - the pull may fail (set CLIENT_IMAGE or CLIENT_NODE in kpt.conf)"
  fi
  say "  pull secrets: ${PSEC:-none}"
  say "  resources: request $CR cpu / $MR, limit $CL cpu / $ML"
  ask "Create $POD?" || { say "cancelled"; return; }
  if [ -n "$NODE" ]; then
    PLACE="  nodeName: $NODE"
  else
    PLACE="  affinity:
    nodeAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        nodeSelectorTerms:
        - matchExpressions:
          - key: workload-type
            operator: NotIn
            values: [\"kafka\"]"
  fi
  PS=""
  for s in $PSEC; do PS="$PS
  - name: $s"; done
  [ -n "$PS" ] && PS="  imagePullSecrets:$PS"
  oc apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $POD
  namespace: $NS
  labels:
    app: kpt-client
  annotations:
    sidecar.istio.io/inject: "false"
spec:
  restartPolicy: Never
$PS
$PLACE
  containers:
  - name: client
    image: $IMG
    imagePullPolicy: IfNotPresent
    command: ["sleep", "infinity"]
    resources:
      requests: {cpu: "$CR", memory: "$MR"}
      limits: {cpu: "$CL", memory: "$ML"}
    volumeMounts:
    - {name: work, mountPath: $WORK}
  volumes:
  - name: work
    emptyDir: {sizeLimit: 4Gi}
EOF
  say "waiting for $POD ..."
  oc wait pod/"$POD" -n "$NS" --for=condition=Ready --timeout=180s || die "$POD not Ready - check: oc describe pod $POD -n $NS"
  oc get pod "$POD" -n "$NS" -o wide
  kx bash -c "test -x $BIN/kafka-producer-perf-test.sh" && say "kafka tools found in $BIN" || say "WARNING: $BIN/kafka-producer-perf-test.sh not found in image"
}

do_pullsecret() {
  [ -n "${CLIENT_IMAGE:-}" ] || die "set CLIENT_IMAGE in kpt.conf first"
  [ -n "${CLIENT_PULL_SECRET:-}" ] || die "set CLIENT_PULL_SECRET in kpt.conf first"
  command -v podman >/dev/null || die "podman not found on bastion"
  REG="${CLIENT_IMAGE%%/*}"
  AF="$DIR/.kpt-auth.json"
  say "registry : $REG"
  say "secret   : $CLIENT_PULL_SECRET in $NS (type kubernetes.io/dockerconfigjson)"
  if oc get secret "$CLIENT_PULL_SECRET" -n "$NS" >/dev/null 2>&1; then
    say "secret $CLIENT_PULL_SECRET already exists in $NS"
    ask "MUTATING: delete and create it again?" || { say "kept existing secret"; return; }
    oc delete secret "$CLIENT_PULL_SECRET" -n "$NS" || die "delete failed"
  fi
  say "podman login (same as your usual pull, --tls-verify=false; login saved only to a temp file):"
  rm -f "$AF"
  ( umask 077; podman login --authfile "$AF" --tls-verify=false "$REG" ) || { rm -f "$AF"; die "podman login failed"; }
  [ -s "$AF" ] || die "login file not written"
  if ask "MUTATING: create secret $CLIENT_PULL_SECRET in $NS from this login?"; then
    oc create secret generic "$CLIENT_PULL_SECRET" -n "$NS" --from-file=.dockerconfigjson="$AF" \
      --type=kubernetes.io/dockerconfigjson || { rm -f "$AF"; die "create secret failed"; }
  else
    say "cancelled"
  fi
  rm -f "$AF"
  say "temp login file removed"
}

do_topics() {
  need_pod
  N=$(topics | wc -l)
  say "MUTATING: create $N topics as <name>$SUFFIX"
  say "  partitions=$PARTS  replication=$RF  min.insync.replicas=$MINISR"
  say "  first: $(topics | head -1)$SUFFIX   last: $(topics | tail -1)$SUFFIX"
  ask "Create $N topics?" || { say "cancelled"; return; }
  ok=0; bad=0
  for t in $(topics); do
    if kx "$BIN/kafka-topics.sh" --bootstrap-server "$BOOT" --create --if-not-exists \
         --topic "$t$SUFFIX" --partitions "$PARTS" --replication-factor "$RF" \
         --config min.insync.replicas="$MINISR" >/dev/null 2>&1; then
      ok=$((ok+1)); say "  ok   $t$SUFFIX"
    else
      bad=$((bad+1)); say "  FAIL $t$SUFFIX"
    fi
  done
  say "created/present: $ok   failed: $bad"
  say "now in cluster: $(pt_list | wc -l) topics ending $SUFFIX"
}

do_payload() {
  need_pod
  command -v python3 >/dev/null || die "python3 not found on bastion"
  TMP="$DIR/payload"
  mkdir -p "$TMP"
  # one file per (size, kind): kind n = notification/OTP style (text+numbers), kind t = plain text
  grep -v '^#' "$CSV" | awk -F, 'NF>=4 {k=($2 ~ /notification|sms|email|push|verification|otp/) ? "n" : "t"; print $4","k}' | sort -u > "$TMP/need.txt"
  python3 - "$TMP" <<'PY'
import os, random, string, sys
out = sys.argv[1]
random.seed(20261210)
AN = string.ascii_letters + string.digits
WORDS = ("payment transaction merchant amount refund status account branch "
         "settlement report record batch processed request customer order "
         "credit debit reference value date bank channel").split()
def note():
    otp = random.randint(100000, 999999)
    txn = "TXN%d%06d" % (20261210, random.randint(0, 999999))
    amt = "%d.%02d" % (random.randint(1, 99999), random.randint(0, 99))
    return random.choice([
        "Dear Customer, your OTP is %d for txn %s of Rs %s. Valid 5 min. Do not share. " % (otp, txn, amt),
        "SBIePay: Rs %s paid to merchant M%07d ref %s on 10-12-2026. OTP %d. " % (amt, random.randint(0, 9999999), txn, otp),
        "Alert: verification code %d for order ORD%08d amount Rs %s. ref %s. " % (otp, random.randint(0, 99999999), amt, txn)])
def text():
    return " ".join(random.choice(WORDS) for _ in range(12)) + " id%08d " % random.randint(0, 99999999)
for line in open(os.path.join(out, "need.txt")):
    kb, kind = line.strip().split(",")
    size = int(float(kb) * 1024)
    path = os.path.join(out, "p_%sk_%s.txt" % (kb, kind))
    with open(path, "w") as f:
        for i in range(1000):
            s = note() if kind == "n" else text()
            while len(s) < size:
                s += " " + "".join(random.choice(AN) for _ in range(random.randint(4, 12)))
            f.write(s[:size] + "\n")
    print("built %s  (1000 lines x %d bytes)" % (os.path.basename(path), size))
PY
  [ $? -eq 0 ] || die "payload build failed"
  kx mkdir -p "$WORK"
  for f in "$TMP"/p_*.txt; do
    oc exec -i -n "$NS" "$POD" -c client -- sh -c "cat > $WORK/$(basename "$f")" < "$f" || die "copy failed: $f"
  done
  say "in pod:"
  kx sh -c "ls -l $WORK/p_*.txt"
}

do_status() {
  oc get pod "$POD" -n "$NS" -o wide 2>/dev/null || say "$POD: not present"
  pod_ok || return
  say "${SUFFIX} topics: $(pt_list | wc -l)"
  say "kpt groups:"
  kx "$BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOT" --list 2>/dev/null | grep '^kpt-' || say "  none"
  say "payload files:"
  kx sh -c "ls -l $WORK/p_*.txt 2>/dev/null" || say "  none (run: ./kpt-setup.sh payload)"
}

do_cleanup() {
  need_pod
  L=$(pt_list)
  G=$(kx "$BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOT" --list 2>/dev/null | grep '^kpt-')
  say "MUTATING cleanup:"
  say "  ${SUFFIX} topics to delete : $(printf '%s\n' "$L" | grep -c .)"
  say "  kpt-* groups to delete: $(printf '%s\n' "$G" | grep -c .)"
  say "  only names ending ${SUFFIX} and groups starting kpt- are touched"
  ask "Delete them?" || { say "cancelled"; return; }
  for t in $L; do
    case "$t" in *"$SUFFIX") kx "$BIN/kafka-topics.sh" --bootstrap-server "$BOOT" --delete --topic "$t" >/dev/null 2>&1 && say "  deleted $t";; esac
  done
  for g in $G; do
    case "$g" in kpt-*) kx "$BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOT" --delete --group "$g" >/dev/null 2>&1 && say "  deleted group $g";; esac
  done
  if ask "Also delete client pod $POD?"; then
    oc delete pod "$POD" -n "$NS"
  fi
  if [ -n "${CLIENT_PULL_SECRET:-}" ] && oc get secret "$CLIENT_PULL_SECRET" -n "$NS" >/dev/null 2>&1; then
    if ask "Also delete pull secret $CLIENT_PULL_SECRET (holds your registry login)?"; then
      oc delete secret "$CLIENT_PULL_SECRET" -n "$NS"
    fi
  fi
}

case "$1" in
  check)   do_check ;;
  pullsecret) do_pullsecret ;;
  pod)     do_pod ;;
  topics)  do_topics ;;
  payload) do_payload ;;
  status)  do_status ;;
  cleanup) do_cleanup ;;
  --version) say "kpt-setup.sh $KPT_SETUP_VERSION" ;;
  *) sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//' ;;
esac
