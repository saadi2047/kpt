#!/bin/bash
# kpt-run.sh - Kafka PT run for perf-kafka
#   ./kpt-run.sh                 new run: asks mode, msg/sec, duration, shows plan + disk check, confirm, start
#   ./kpt-run.sh --watch [RUN]   live screen of a running test (Ctrl+C closes only the viewer)
#   ./kpt-run.sh --attach [RUN]  after a disconnect: restarts the background monitor if it died, then shows the live screen
#   ./kpt-run.sh --stop [RUN]    stop producers + consumers of a run
#   ./kpt-run.sh --report [RUN]  rebuild the HTML report of a run
#   ./kpt-run.sh --list          list runs
# RUN defaults to the latest run in ./runs
KPT_RUN_VERSION="2026-12-11.1"

DIR="$(cd "$(dirname "$0")" && pwd)"
[ -f "$DIR/kpt.conf" ] || { echo "ERROR: kpt.conf not found in $DIR"; exit 1; }
# shellcheck source=kpt.conf
. "$DIR/kpt.conf"
CSV="$DIR/topics.csv"
RUNS="$DIR/runs"
BRK_SEL="strimzi.io/cluster=${CLUSTER},strimzi.io/broker-role=true"
NOTIF_RE='notification|sms|email|push|verification|otp'

say()  { printf '%s\n' "$*"; }
die()  { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
ask()  { printf '%s [y/N]: ' "$1"; read -r a; [ "$a" = "y" ] || [ "$a" = "Y" ]; }
kx()   { oc exec -n "$NS" "$POD" -c client -- "$@"; }
pod_ok() { [ "$(oc get pod "$POD" -n "$NS" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Running" ]; }
isnum() { case "$1" in ''|*[!0-9]*) return 1;; esac; [ "$1" -gt 0 ]; }
latest_run() { ls -1d "$RUNS"/kpt_* 2>/dev/null | tail -n 1; }
pick_run() {
  if [ -n "$1" ]; then
    if [ -d "$1" ]; then RD="$(cd "$1" && pwd)"; else RD="$RUNS/$1"; fi
  else
    RD="$(latest_run)"
  fi
  [ -n "$RD" ] && [ -f "$RD/run.env" ] || die "run not found (see ./kpt-run.sh --list)"
}

# background monitor: survives SSH/network drops (nohup + setsid), builds the report at the end
mon_alive() { pgrep -f "kpt-monitor.py $1\$" >/dev/null 2>&1; }
start_bg() {
  if mon_alive "$1"; then say "monitor already running in background for $(basename "$1")"; return; fi
  ( cd "$DIR" && KPT_BG=1 nohup setsid bash -c "python3 '$DIR/kpt-monitor.py' '$1'; [ -f '$1/monitor.done' ] && python3 '$DIR/kpt-report.py' '$1'" \
      > "$1/monitor.log" 2>&1 < /dev/null & )
  sleep 2
  mon_alive "$1" && say "monitor started in background (log: $1/monitor.log)" || say "WARNING: background monitor did not start - see $1/monitor.log"
}
# viewer only: Ctrl+C closes the viewer, the test and the monitor keep running
watch_run() {
  local rd="$1" run; run="$(basename "$1")"
  trap 'printf "\n"; say "viewer closed - test keeps running.  re-open: ./kpt-run.sh --watch $run   stop: ./kpt-run.sh --stop $run"; exit 0' INT
  while :; do
    printf '\033[2J\033[H'
    if [ -f "$rd/screen.txt" ]; then cat "$rd/screen.txt"; else say "waiting for the first monitor cycle ..."; fi
    printf '\033[90mVIEWER (Ctrl+C = close viewer only, test keeps running) | stop: ./kpt-run.sh --stop %s\033[0m\n' "$run"
    if [ -f "$rd/report.html" ] && ! mon_alive "$rd"; then
      say ""; tail -n 8 "$rd/monitor.log" 2>/dev/null; say "report: $rd/report.html"; exit 0
    fi
    if ! mon_alive "$rd" && [ ! -f "$rd/monitor.done" ]; then
      say ""; say "WARNING: background monitor is not running. restart it: ./kpt-run.sh --attach $run"; exit 1
    fi
    sleep 5
  done
}

# menu "title" "manual prompt" default_no option1 option2 ...   -> answer in VAL (Enter = default_no)
menu() {
  local title="$1" mprompt="$2" def="$3" c i
  shift 3
  local opts=("$@")
  while :; do
    say ""
    say "$title"
    i=1
    for o in "${opts[@]}"; do
      if [ "$i" = "$def" ]; then say "  $i) $o   <- default"; else say "  $i) $o"; fi
      i=$((i+1))
    done
    say "  $i) Manual - type your own value"
    printf 'Choice [Enter = %s]: ' "$def"
    read -r c
    [ -z "$c" ] && c="$def"
    if isnum "$c" && [ "$c" -lt "$i" ]; then VAL="${opts[$((c-1))]}"; return; fi
    if [ "$c" = "$i" ]; then printf '%s: ' "$mprompt"; read -r VAL; return; fi
    say "  invalid choice, try again"
  done
}
# keep only whole numbers from VAL (drops notes like "(300 TPS)")
nums_only() { local out="" w v="${1%%(*}"; for w in $v; do isnum "$w" && out="$out $w"; done; echo "${out# }"; }

# ---------------------------------------------------------------- sub-commands
case "$1" in
  --list)
    ls -1d "$RUNS"/kpt_* 2>/dev/null | while read -r d; do
      st="running/unknown"; [ -f "$d/monitor.done" ] && st="finished"
      [ -f "$d/report.html" ] && st="$st, report"
      printf '%s  %s  rates=%s mins=%s\n' "$(basename "$d")" "$st" \
        "$(. "$d/run.env"; echo "$EFF_RATES")" "$(. "$d/run.env"; echo "$MINS")"
    done
    exit 0 ;;
  --attach)
    pick_run "$2"
    if [ -f "$RD/monitor.done" ]; then
      [ -f "$RD/report.html" ] || python3 "$DIR/kpt-report.py" "$RD"
      say "run finished. report: $RD/report.html"; exit 0
    fi
    start_bg "$RD"
    watch_run "$RD" ;;
  --watch)
    pick_run "$2"
    watch_run "$RD" ;;
  --stop)
    pick_run "$2"
    # shellcheck disable=SC1091
    PR="$(. "$RD/run.env"; echo "$PR")"
    ask "Stop all producers and consumers of $(basename "$RD")?" || exit 0
    kx bash "$PR/stop.sh" manual prod && say "producers stopped, consumers draining 30s ..."
    sleep 30
    kx bash "$PR/stop.sh" manual all && say "stopped. Collect data + report: ./kpt-run.sh --attach $(basename "$RD")"
    exit 0 ;;
  --report)
    pick_run "$2"
    python3 "$DIR/kpt-report.py" "$RD"
    exit 0 ;;
  --version) say "kpt-run.sh $KPT_RUN_VERSION"; exit 0 ;;
  "") ;;
  *) sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
esac

# ---------------------------------------------------------------- preflight
[ -f "$CSV" ] || die "topics.csv not found in $DIR"
command -v python3 >/dev/null || die "python3 not found on bastion"
[ -f "$DIR/kpt-monitor.py" ] && [ -f "$DIR/kpt-report.py" ] || die "kpt-monitor.py / kpt-report.py missing in $DIR"
say "== Kafka PT  (kpt-run.sh $KPT_RUN_VERSION) =="
say "checking ..."
pod_ok || die "client pod $POD not Running - run: ./kpt-setup.sh pod"
NB=$(oc get pod -n "$NS" -l "$BRK_SEL" --no-headers 2>/dev/null | grep -c ' Running ')
[ "$NB" -ge 3 ] || die "only $NB broker pods Running in $NS"
NT=$(grep -v '^#' "$CSV" | grep -c ',')
NPT=$(kx "$BIN/kafka-topics.sh" --bootstrap-server "$BOOT" --list 2>/dev/null | grep -c -- "${SUFFIX}\$")
NPAY=$(kx bash -c "ls $WORK/p_*.txt 2>/dev/null" | grep -c 'p_')
say "  brokers Running : $NB"
say "  topics.csv      : $NT topics"
say "  ${SUFFIX} topics     : $NPT in cluster"
say "  payload files   : $NPAY in pod"
[ "$NPAY" -ge 1 ] || die "no payload files in pod - run: ./kpt-setup.sh payload"
if [ "$NPT" -lt "$NT" ]; then
  say "WARNING: cluster has fewer ${SUFFIX} topics ($NPT) than topics.csv ($NT) - run: ./kpt-setup.sh topics"
  ask "Continue anyway?" || exit 1
fi
# every payload file the plan needs must exist in the pod
NEED=$(grep -v '^#' "$CSV" | awk -F, -v re="$NOTIF_RE" -v w="$WORK" 'NF>=4 {k=($2 ~ re)?"n":"t"; print w"/p_"$4"k_"k".txt"}' | sort -u)
for p in $NEED; do kx bash -c "test -s $p" || die "payload $p missing in pod - run: ./kpt-setup.sh payload"; done

# ---------------------------------------------------------------- questions
BASE=$(grep -v '^#' "$CSV" | awk -F, 'NF>=4 {s+=$3} END {print s+0}')
menu "Run mode:" "type 1 or 2" 1 "Single rate" "Step mode (ramp up, one run)"
case "$VAL" in "Single rate"|1) MODE=single ;; "Step mode (ramp up, one run)"|2) MODE=step ;; *) die "invalid mode" ;; esac

if [ "$MODE" = "single" ]; then
  menu "Messages per second (total, all topics):" "Enter msg/sec" 1 "$BASE  (300 TPS, as per sheet)" "2500" "5000" "10000"
  RATES=$(nums_only "$VAL"); set -- $RATES
  [ $# -eq 1 ] || die "enter one whole number"
  menu "Duration (minutes):" "Enter minutes" 3 "15" "30" "60" "120"
  MINS=$(nums_only "$VAL"); isnum "$MINS" || die "enter whole minutes"
else
  menu "Step rates (msg/sec, low to high):" "Enter rates separated by space" 2 \
       "1000 2500 5000 10000" "$BASE $((BASE*2)) $((BASE*3)) $((BASE*4))  (1x-4x of 300 TPS)" "$BASE 2500 5000 7500 10000"
  RATES=$(nums_only "$VAL"); set -- $RATES
  [ $# -ge 2 ] || die "step mode needs at least 2 rates"
  menu "Minutes per step:" "Enter minutes" 2 "5" "10" "15" "30"
  MINS=$(nums_only "$VAL"); isnum "$MINS" || die "enter whole minutes"
fi
NSTEP=$(echo "$RATES" | wc -w)

# ---------------------------------------------------------------- plan
RUN="kpt_$(date +%Y%m%d_%H%M%S)"
TAG="$(date +%m%d%H%M)"
RD="$RUNS/$RUN"
PR="$WORK/$RUN"
mkdir -p "$RD" || die "cannot create $RD"
# per topic: msg/s = round(base x rate/BASE), at least 1. records = msg/s x minutes x 60
grep -v '^#' "$CSV" | awk -F, -v rates="$RATES" -v mins="$MINS" -v sfx="$SUFFIX" -v w="$WORK" -v re="$NOTIF_RE" '
  NF>=4 { n++; cat[n]=$1; top[n]=$2; base[n]=$3; kb[n]=$4; np[n]=(NF>=5 && $5+0>=1) ? int($5) : 1; tot+=$3 }
  END {
    ns = split(rates, R, " ")
    print "step,rate_req,minutes,category,topic,msg_s,size_kb,records,payload,heap,producers"
    for (s = 1; s <= ns; s++) {
      f = R[s] / tot
      for (i = 1; i <= n; i++) {
        m = int(base[i] * f + 0.5); if (m < 1) m = 1
        k = (top[i] ~ re) ? "n" : "t"
        heap = (kb[i] + 0 >= 5) ? "256m" : "192m"
        pn = (np[i] > m) ? m : np[i]
        printf "%d,%d,%d,%s,%s%s,%d,%s,%d,%s/p_%sk_%s.txt,%s,%d\n", s, R[s], mins, cat[i], top[i], sfx, m, kb[i], m * mins * 60, w, kb[i], k, heap, pn
      }
    }
  }' > "$RD/plan.csv"

# effective rate per step (after rounding) and bytes per step
EFF_RATES=$(awk -F, 'NR>1 {e[$1]+=$6} END {for (s=1; s in e; s++) printf "%s%d", (s>1?" ":""), e[s]}' "$RD/plan.csv")
STEP_BYTES=$(awk -F, 'NR>1 {b[$1]+=$6*$7*1024*$3*60} END {for (s=1; s in b; s++) printf "%s%.0f", (s>1?" ":""), b[s]}' "$RD/plan.csv")
TOTAL_BYTES=$(echo "$STEP_BYTES" | awk '{for(i=1;i<=NF;i++) t+=$i} END {printf "%.0f", t*1.05}')

say ""
say "== PLAN: $RUN =="
say "mode: $MODE   steps: $NSTEP   minutes per step: $MINS   topics: $NT   partitions $PARTS  RF $RF  minISR $MINISR  acks=all"
printf '%-6s %10s %10s %9s %8s %16s\n' "STEP" "REQ msg/s" "EFF msg/s" "MB/s" "MINUTES" "GB per broker"
i=1
for r in $RATES; do
  e=$(echo "$EFF_RATES" | cut -d' ' -f"$i")
  b=$(echo "$STEP_BYTES" | cut -d' ' -f"$i")
  awk -v s="$i" -v r="$r" -v e="$e" -v b="$b" -v m="$MINS" 'BEGIN {printf "%-6s %10d %10d %9.2f %8d %16.2f\n", s, r, e, b/(m*60)/1048576, m, b/1073741824}'
  i=$((i+1))
done
say ""
say "per category, last step:"
awk -F, -v s="$NSTEP" 'NR>1 && $1==s {c[$4]++; m[$4]+=$6; b[$4]+=$6*$7; p[$4]+=$11} END {for (k in c) printf "  %-12s %3d topics %8d msg/s %8.2f MB/s %4d producers\n", k, c[k], m[k], b[k]/1024, p[k]}' "$RD/plan.csv" | sort
say "producer processes per step: $(awk -F, 'NR>1 && $1==1 {s+=$11} END {print s}' "$RD/plan.csv")   settings: acks=all ${PRODUCER_PROPS:-}"
say "note: RF=3 on 3 brokers -> every broker stores one full copy of all data"

# ---------------------------------------------------------------- disk check
say ""
say "== DISK CHECK (limit ${DISK_LIMIT_PCT}% per broker, +5% index overhead in estimate) =="
BLOCK=0
for b in $(oc get pod -n "$NS" -l "$BRK_SEL" -o name); do
  b="${b#pod/}"
  D=$(oc exec -n "$NS" "$b" -c kafka -- df -P /var/lib/kafka/data-0 /var/lib/kafka/data-1 2>/dev/null | awk 'NR>1 {print $2, $3}')
  [ -n "$D" ] || die "could not read disks of $b"
  echo "$D" | awk -v b="$b" -v add="$TOTAL_BYTES" -v lim="$DISK_LIMIT_PCT" '
    {n++; sz[n]=$1*1024; us[n]=$2*1024; S+=$1*1024; U+=$2*1024}
    END {
      after = (U + add) / S * 100
      st = (after > lim) ? "BLOCK" : "ok"
      printf "  %-32s used %7.1f GB of %7.1f GB (%4.1f%%) -> after run ~%7.1f GB (%4.1f%%)  %s\n", b, U/1073741824, S/1073741824, U/S*100, (U+add)/1073741824, after, st
      for (i = 1; i <= n; i++) { d = (us[i] + add*2/3) / sz[i] * 100
        if (d > 80) printf "    WARNING data-%d could reach %.1f%% if 2/3 of the data lands on it\n", i-1, d }
      if (after > lim) exit 3
    }' || BLOCK=1
done
if [ "$BLOCK" -eq 1 ]; then
  say "BLOCKED: this run would push a broker past ${DISK_LIMIT_PCT}%. Use a lower rate or fewer minutes."
  rm -rf "$RD"
  exit 1
fi
TOTAL_MIN=$((NSTEP * MINS))
say ""
say "estimated time: ${TOTAL_MIN} min load + ~2-4 min start/drain"
say "monitor refresh every ${INTERVAL}s, auto-stop if a broker disk passes $((DISK_LIMIT_PCT + 10))%"
say "Ctrl+C during the run gives: stop test / detach / continue"
ask "START the load test now?" || { say "cancelled"; rm -rf "$RD"; exit 0; }

# ---------------------------------------------------------------- build pod scripts
CATS=$(awk -F, 'NR>1 && $1==1 {print $4}' "$RD/plan.csv" | awk '!s[$0]++')
NCAT=$(echo "$CATS" | wc -l)
{
  echo '#!/bin/bash'
  echo "# generated by kpt-run.sh for $RUN"
  echo "R=$PR"
  echo "B=$BIN"
  echo "BOOT=$BOOT"
  echo "TAG=$TAG"
  echo "NCAT=$NCAT"
  echo "SFX=$SUFFIX"
  echo "PP=\"${PRODUCER_PROPS:-}\""
  cat <<'EOS'
echo $$ > $R/start.pid
mkdir -p $R/jlogs
export LOG_DIR=$R/jlogs
export KAFKA_JVM_PERFORMANCE_OPTS="-server -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -XX:MaxMetaspaceSize=128m -XX:ReservedCodeCacheSize=32m -Xss512k -Djava.awt.headless=true"
cd $R || exit 1
ev() { echo "$(date +%s) $*" >> $R/events.log; }
cons() {
  for i in 1 2 3; do
    KAFKA_HEAP_OPTS="-Xms32m -Xmx192m" nohup $B/kafka-console-consumer.sh --bootstrap-server $BOOT \
      --include "$2" --group "$1" --consumer-property client.id="$1-c$i" \
      --consumer-property auto.offset.reset=latest > /dev/null 2> "$R/cons_$1_c$i.err" < /dev/null &
    echo $! >> $R/cons.pids
  done
}
# prod <step> <topic> <records> <msg/s> <payload> <heap> <producer no>
prod() {
  KAFKA_HEAP_OPTS="-Xms32m -Xmx$6" nohup $B/kafka-producer-perf-test.sh --topic "$2" --num-records "$3" \
    --throughput "$4" --payload-file "$5" \
    --producer-props bootstrap.servers=$BOOT acks=all $PP client.id="kpt-p-$2-$7" > "$R/prod_$1_$2__p$7.log" 2>&1 < /dev/null &
  echo $! >> $R/prod_$1.pids
}
waitpids() { local p; for p in $(cat "$1" 2>/dev/null); do wait "$p" 2>/dev/null; done; }
ev START
EOS
  for c in $CATS; do
    RE=$(awk -F, -v c="$c" 'NR>1 && $1==1 && $4==c {t=$5; gsub(/\./, "\\.", t); s = s (s==""?"":"|") t} END {print "^(" s ")$"}' "$RD/plan.csv")
    echo "cons kpt-$c-$TAG '$RE'"
  done
  cat <<'EOS'
ev CONSUMERS_STARTED
ready=0; n=0
while [ $n -lt 36 ]; do
  sleep 5; n=$((n+1)); c=0
  while read -r g rest; do
    case "$g" in kpt-*-$TAG) set -- $rest; [ "${@: -2:1}" = "Stable" ] && [ "${@: -1}" = "3" ] && c=$((c+1));; esac
  done < <($B/kafka-consumer-groups.sh --bootstrap-server $BOOT --describe --all-groups --state 2>/dev/null)
  ev GROUPS_STABLE $c of $NCAT
  if [ "$c" -ge "$NCAT" ]; then ready=1; break; fi
done
if [ $ready -eq 1 ]; then ev CONSUMERS_READY; else ev CONSUMERS_TIMEOUT; fi
sleep 5
$B/kafka-get-offsets.sh --bootstrap-server $BOOT --topic ".*${SFX}\$" > $R/offsets_start.txt 2> $R/offsets_start.err
ev OFFSETS_START
EOS
  awk -F, 'NR>1 {
      if ($1 != cur) {
        if (cur != "") printf "waitpids $R/prod_%s.pids\nev STEP_END %s\n$B/kafka-get-offsets.sh --bootstrap-server $BOOT --topic \".*${SFX}\\$\" > $R/offsets_step_%s.txt 2>&1\n", cur, cur, cur
        cur = $1
        printf "ev STEP_START %s %s %s\n", $1, $2, $3
      }
      n = ($11 + 0 >= 1) ? $11 + 0 : 1; b = int($6 / n); r = $6 - b * n
      for (j = 1; j <= n; j++) { rt = b + ((j <= r) ? 1 : 0); if (rt >= 1) printf "prod %s %s %d %d %s %s %d\n", $1, $5, rt * $3 * 60, rt, $9, $10, j }
    }
    END { printf "waitpids $R/prod_%s.pids\nev STEP_END %s\n$B/kafka-get-offsets.sh --bootstrap-server $BOOT --topic \".*${SFX}\\$\" > $R/offsets_step_%s.txt 2>&1\n", cur, cur, cur }' "$RD/plan.csv"
  cat <<'EOS'
$B/kafka-get-offsets.sh --bootstrap-server $BOOT --topic ".*${SFX}\$" > $R/offsets_end.txt 2> $R/offsets_end.err
ev PRODUCERS_DONE
EOS
} > "$RD/start.sh"

cat > "$RD/stop.sh" <<EOS
#!/bin/bash
# generated by kpt-run.sh for $RUN - stops start.sh, producers, consumers
R=$PR
EOS
cat >> "$RD/stop.sh" <<'EOS'
# usage: stop.sh <reason> [prod|all]   prod = stop producers only (consumers keep draining)
WHAT=${2:-all}
[ -f $R/start.pid ] && kill $(cat $R/start.pid) 2>/dev/null
L="$R/prod_*.pids"
[ "$WHAT" = "all" ] && L="$L $R/cons.pids"
for f in $L; do
  [ -f "$f" ] || continue
  for p in $(cat "$f"); do kill "$p" 2>/dev/null; done
done
sleep 3
for f in $L; do
  [ -f "$f" ] || continue
  for p in $(cat "$f"); do kill -9 "$p" 2>/dev/null; done
done
if [ "$WHAT" = "all" ]; then
  echo "$(date +%s) STOPPED ${1:-manual}" >> $R/events.log
else
  echo "$(date +%s) PRODUCERS_STOPPED ${1:-manual}" >> $R/events.log
fi
EOS

{
  echo "RUN=\"$RUN\""
  echo "RD=\"$RD\""
  echo "PR=\"$PR\""
  echo "NS=\"$NS\""
  echo "CLUSTER=\"$CLUSTER\""
  echo "BOOT=\"$BOOT\""
  echo "POD=\"$POD\""
  echo "BIN=\"$BIN\""
  echo "SUFFIX=\"$SUFFIX\""
  echo "TAG=\"$TAG\""
  echo "METRICS_PORT=\"$METRICS_PORT\""
  echo "INTERVAL=\"$INTERVAL\""
  echo "DRAIN_MAX=\"$DRAIN_MAX\""
  echo "DISK_LIMIT_PCT=\"$DISK_LIMIT_PCT\""
  echo "MODE=\"$MODE\""
  echo "RATES=\"$RATES\""
  echo "EFF_RATES=\"$EFF_RATES\""
  echo "MINS=\"$MINS\""
  echo "NSTEP=\"$NSTEP\""
  echo "BASE=\"$BASE\""
  echo "PARTS=\"$PARTS\""
  echo "RF=\"$RF\""
  echo "MINISR=\"$MINISR\""
  echo "PRODUCER_PROPS=\"${PRODUCER_PROPS:-}\""
  echo "CREATED=\"$(date +%s)\""
} > "$RD/run.env"

# ---------------------------------------------------------------- launch
say ""
say "starting $RUN ..."
oc exec -i -n "$NS" "$POD" -c client -- bash -c "mkdir -p $PR && cat > $PR/start.sh" < "$RD/start.sh" || die "copy start.sh failed"
oc exec -i -n "$NS" "$POD" -c client -- bash -c "cat > $PR/stop.sh" < "$RD/stop.sh" || die "copy stop.sh failed"
oc exec -n "$NS" "$POD" -c client -- bash -c "nohup bash $PR/start.sh > $PR/start.log 2>&1 < /dev/null &" || die "launch failed"
say "load started in pod (consumers first, producers after groups are Stable)"
sleep 2
if [ "${BG_MONITOR:-1}" = "1" ]; then
  start_bg "$RD"
  say "the test now runs independent of this SSH session."
  say "  live screen : ./kpt-run.sh --watch $RUN   (Ctrl+C closes the viewer only)"
  say "  stop test   : ./kpt-run.sh --stop $RUN"
  say "  report      : built automatically at the end -> $RD/report.html"
  sleep 3
  watch_run "$RD"
fi
python3 "$DIR/kpt-monitor.py" "$RD"
if [ -f "$RD/monitor.done" ]; then
  python3 "$DIR/kpt-report.py" "$RD"
else
  say "monitor detached - test may still be running in the pod."
  say "  re-open : ./kpt-run.sh --attach $RUN"
  say "  stop    : ./kpt-run.sh --stop $RUN"
fi
