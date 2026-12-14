#!/usr/bin/env python3
# kpt-monitor.py - live monitor for a Kafka PT run (Python 3.6+)
#   python3 kpt-monitor.py runs/<RUN>
# Collects every INTERVAL s: producers, topic offsets, consumer groups, broker JMX,
# Kafka pod CPU/mem, Kafka node CPU/mem, broker disks. Writes CSVs into the run dir.
# Ends by itself when producers are done and consumers have drained (or DRAIN_MAX).
import csv
import os
import re
import subprocess
import sys
import threading
import time

VERSION = "2026-12-14.1"

# ------------------------------------------------------------------ helpers
def run(cmd, timeout=90, inp=None):
    """Run a command, never raise. Returns (rc, stdout, stderr)."""
    try:
        p = subprocess.Popen(cmd, stdin=subprocess.PIPE if inp is not None else subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             encoding="utf-8", errors="replace")
    except OSError as e:
        return 127, "", str(e)
    try:
        out, err = p.communicate(input=inp, timeout=timeout)
        return p.returncode, out or "", err or ""
    except subprocess.TimeoutExpired:
        p.kill()
        try:
            out, err = p.communicate(timeout=10)
        except Exception:
            out, err = "", ""
        return 124, out or "", "timeout after %ss" % timeout


def load_env(path):
    env = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"')
    return env


def fnum(s):
    try:
        return float(s)
    except (TypeError, ValueError):
        return None


def cpu_m(s):
    """'271m' -> 271, '2' -> 2000 (millicores)"""
    s = (s or "").strip()
    try:
        if s.endswith("m"):
            return float(s[:-1])
        if s.endswith("n"):
            return float(s[:-1]) / 1e6
        return float(s) * 1000.0
    except ValueError:
        return None


def mem_mi(s):
    """'8959Mi' -> 8959, '1Gi' -> 1024, '512Ki' -> 0.5"""
    s = (s or "").strip()
    units = {"Ki": 1 / 1024.0, "Mi": 1.0, "Gi": 1024.0, "Ti": 1048576.0, "K": 1 / 1024.0, "M": 1.0, "G": 1024.0}
    for u in ("Ki", "Mi", "Gi", "Ti", "K", "M", "G"):
        if s.endswith(u):
            try:
                return float(s[:-len(u)]) * units[u]
            except ValueError:
                return None
    try:
        return float(s) / 1048576.0
    except ValueError:
        return None


def short(node):
    return (node or "").split(".")[0]


def fmt(v, d=0, w=None):
    if v is None:
        s = "-"
    else:
        s = ("%." + str(d) + "f") % v
    return s if w is None else s.rjust(w)


def hms(sec):
    if sec is None or sec < 0:
        return "--:--"
    sec = int(sec)
    h, r = divmod(sec, 3600)
    m, s = divmod(r, 60)
    return "%d:%02d:%02d" % (h, m, s) if h else "%02d:%02d" % (m, s)


def fetch_pod_resources(ns):
    """first container of every pod: requests / limits (None = not set)"""
    rc, out, _ = run(["oc", "get", "pod", "-n", ns, "-o",
                      'jsonpath={range .items[*]}{.metadata.name}{"|"}{.spec.containers[0].resources.requests.cpu}{"|"}'
                      '{.spec.containers[0].resources.requests.memory}{"|"}{.spec.containers[0].resources.limits.cpu}{"|"}'
                      '{.spec.containers[0].resources.limits.memory}{"\\n"}{end}'], 30)
    res = {}
    for line in out.splitlines():
        p = line.split("|")
        if len(p) == 5 and p[0]:
            res[p[0]] = (cpu_m(p[1]) if p[1] else None, mem_mi(p[2]) if p[2] else None,
                         cpu_m(p[3]) if p[3] else None, mem_mi(p[4]) if p[4] else None)
    return res


class CsvOut(object):
    def __init__(self, path, header):
        new = not os.path.exists(path) or os.path.getsize(path) == 0
        self.f = open(path, "a", newline="")
        self.w = csv.writer(self.f)
        if new:
            self.w.writerow(header)
            self.f.flush()

    def row(self, r):
        self.w.writerow(r)

    def flush(self):
        self.f.flush()


# ------------------------------------------------------------------ prometheus text
LINE_RE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)')
LAB_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')
WANT = ("kafka_server_brokertopicmetrics_", "kafka_server_replicamanager_", "kafka_network_requestmetrics_totaltimems",
        "jvm_memory_bytes_", "jvm_memory_used_bytes", "jvm_memory_max_bytes", "jvm_gc_collection_seconds",
        "process_cpu_seconds_total")


def parse_prom(text):
    out = []
    for line in text.splitlines():
        if not line or line[0] == "#" or not line.startswith(WANT):
            continue
        m = LINE_RE.match(line)
        if not m:
            continue
        v = fnum(m.group(4))
        if v is None:
            continue
        labels = dict(LAB_RE.findall(m.group(3) or ""))
        out.append((m.group(1), labels, v))
    return out


def broker_values(series):
    """reduce parsed series to the numbers we use (counters stay raw)"""
    r = {}

    def add(k, v):
        r[k] = r.get(k, 0.0) + v
    for name, lab, v in series:
        if name.startswith("kafka_server_brokertopicmetrics_") and "topic" not in lab:
            key = name[len("kafka_server_brokertopicmetrics_"):]
            if key in ("messagesin_total", "bytesin_total", "bytesout_total", "replicationbytesin_total",
                       "replicationbytesout_total", "failedproducerequests_total", "failedfetchrequests_total"):
                add("c_" + key, v)
        elif name == "kafka_server_replicamanager_underreplicatedpartitions":
            r["urp"] = v
        elif name == "kafka_server_replicamanager_isrshrinks_total":
            add("c_isrshrinks_total", v)
        elif name == "kafka_server_replicamanager_partitioncount":
            r["partitions"] = v
        elif name == "kafka_network_requestmetrics_totaltimems":
            q = lab.get("quantile")
            req = lab.get("request")
            if req in ("Produce", "FetchConsumer", "FetchFollower") and q in ("0.50", "0.99"):
                r["lat_%s_%s" % (req, q)] = v
        elif name in ("jvm_memory_bytes_used", "jvm_memory_used_bytes") and lab.get("area") == "heap":
            r["heap_used"] = v
        elif name in ("jvm_memory_bytes_max", "jvm_memory_max_bytes") and lab.get("area") == "heap":
            r["heap_max"] = v
        elif name == "jvm_gc_collection_seconds_sum":
            add("c_gc_seconds", v)
        elif name == "process_cpu_seconds_total":
            r["c_cpu_seconds"] = v
    return r


# ------------------------------------------------------------------ main monitor
class Monitor(object):
    def __init__(self, rd):
        self.rd = rd
        self.env = load_env(os.path.join(rd, "run.env"))
        e = self.env
        self.ns, self.pod, self.pr = e["NS"], e["POD"], e["PR"]
        self.cluster, self.boot, self.bin = e["CLUSTER"], e["BOOT"], e["BIN"]
        self.sfx, self.tag = e["SUFFIX"], e["TAG"]
        self.interval = max(5, int(e.get("INTERVAL", "15")))
        self.drain_max = int(e.get("DRAIN_MAX", "180"))
        self.disk_lim = float(e.get("DISK_LIMIT_PCT", "70"))
        self.port = e.get("METRICS_PORT", "9404")
        self.nstep = int(e["NSTEP"])
        self.mins = int(e["MINS"])
        self.eff = [int(x) for x in e["EFF_RATES"].split()]
        # plan
        self.plan = {}            # step -> {topic: row}
        self.cat_of = {}
        with open(os.path.join(rd, "plan.csv")) as f:
            for r in csv.DictReader(f):
                s = int(r["step"])
                self.plan.setdefault(s, {})[r["topic"]] = r
                self.cat_of[r["topic"]] = r["category"]
        self.cats = []
        for t, c in self.cat_of.items():
            if c not in self.cats:
                self.cats.append(c)
        self.prev = {}            # key -> (ts, value) for rates
        self.cycle = 0
        self.t0 = time.time()
        self.drain_t = None
        self.zero_lag = 0
        self.stop_reason = None
        self.last = {}
        self.restart0 = {}
        self.warn = []
        self.nodes_alloc = {}
        self.pres = {}            # pod -> (req_cpu_m, req_mem_mi, lim_cpu_m, lim_mem_mi)
        self.pstat = {}           # pod -> [samples, cpu_sum, cpu_peak, mem_sum, mem_peak] during load ("__kafka__" = brokers+controllers)
        self.xalloc = {}          # allocatable of non-Kafka nodes that run perf-kafka pods
        self.xtried = set()
        self.missing = set()
        self.started_epoch = None
        conf_p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "kpt.conf")
        conf = load_env(conf_p) if os.path.exists(conf_p) else {}
        self.bg = os.environ.get("KPT_BG") == "1"    # background mode: no terminal, frames only in screen.txt
        self.color = (os.environ.get("NO_COLOR") is None and conf.get("COLOR", "1") != "0"
                      and (sys.stdout.isatty() or self.bg or os.environ.get("FORCE_COLOR") is not None))
        o = lambda n, h: CsvOut(os.path.join(rd, n), h)
        self.c_pods = o("samples_pods.csv", ["ts", "elapsed_s", "phase", "step", "pod", "node", "role", "cpu_m", "mem_mi", "restarts"])
        self.c_nodes = o("samples_nodes.csv", ["ts", "elapsed_s", "phase", "step", "node", "cpu_m", "cpu_pct", "mem_mi", "mem_pct", "kafka_cpu_m", "kafka_mem_mi"])
        self.c_disk = o("samples_disk.csv", ["ts", "elapsed_s", "phase", "step", "broker", "mount", "used_kb", "size_kb"])
        self.c_brk = o("samples_broker.csv", ["ts", "elapsed_s", "phase", "step", "broker", "msg_in_s", "mb_in_s", "mb_out_s",
                                              "repl_in_mb_s", "repl_out_mb_s", "urp", "isr_shrink_s", "failed_prod_s",
                                              "produce_p50_ms", "produce_p99_ms", "fetch_cons_p99_ms", "fetch_foll_p99_ms",
                                              "heap_used_mb", "heap_max_mb", "gc_ms_s", "jvm_cpu_cores"])
        self.c_top = o("samples_topics.csv", ["ts", "elapsed_s", "phase", "step", "category", "topic", "target_msg_s",
                                              "offset_msg_s", "prod_log_msg_s", "prod_log_mb_s", "prod_avg_ms", "prod_max_ms", "prod_errors", "end_offset_total"])
        self.c_grp = o("samples_groups.csv", ["ts", "elapsed_s", "phase", "step", "group", "members", "committed", "lag", "consumed_s"])

    # -------------------------------------------------------------- collection
    def client_script(self):
        return r'''R=%(pr)s; B=%(bin)s; BOOT=%(boot)s
echo "##EVENTS"; cat $R/events.log 2>/dev/null
echo "##STARTLOG"; tail -n 5 $R/start.log 2>/dev/null
echo "##PROD"
for f in $R/prod_*.log; do
  [ -f "$f" ] || continue
  e=0; last=""
  while IFS= read -r l; do
    case "$l" in *Exception*|*ERROR*) e=$((e+1));; esac
    case "$l" in *"records sent"*) last="$l";; esac
  done < "$f"
  echo "${f##*/}|$e|$last"
done
echo "##CONSERR"
for f in $R/cons_*.err; do
  [ -f "$f" ] || continue
  e=0
  while IFS= read -r l; do case "$l" in *Exception*|*ERROR*) e=$((e+1));; esac; done < "$f"
  echo "${f##*/}|$e"
done
echo "##OFFSETS"; $B/kafka-get-offsets.sh --bootstrap-server $BOOT --topic '.*%(sfx)s$' 2>&1
echo "##GROUPS"
$B/kafka-consumer-groups.sh --bootstrap-server $BOOT --describe --all-groups 2>&1 | while IFS= read -r l; do
  case "$l" in kpt-*|GROUP*|*Exception*|*ERROR*) echo "$l";; esac
done
echo "##END"
''' % {"pr": self.pr, "bin": self.bin, "boot": self.boot, "sfx": self.sfx}

    def broker_script(self):
        return (r'df -P /var/lib/kafka/data-0 /var/lib/kafka/data-1 2>/dev/null; echo "##METRICS"; '
                r'(curl -s -m 15 http://127.0.0.1:%(p)s/metrics 2>/dev/null || '
                r'(exec 3<>/dev/tcp/127.0.0.1/%(p)s && printf "GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n" >&3 && cat <&3))'
                ) % {"p": self.port}

    def collect(self):
        jobs = {
            "pods": ["oc", "get", "pod", "-n", self.ns, "-o",
                     'jsonpath={range .items[*]}{.metadata.name}{" "}{.spec.nodeName}{" "}{.status.phase}{" "}'
                     '{.status.containerStatuses[0].restartCount}{"\\n"}{end}'],
            "top_pods": ["oc", "adm", "top", "pod", "-n", self.ns, "--no-headers"],
            "client": ["oc", "exec", "-n", self.ns, self.pod, "-c", "client", "--", "bash", "-c", self.client_script()],
        }
        brokers = self.last.get("brokers", [])
        knodes = self.last.get("knodes", [])
        for n in knodes:
            jobs["tn:" + n] = ["oc", "adm", "top", "node", n, "--no-headers"]
        for b in brokers:
            jobs["b:" + b] = ["oc", "exec", "-n", self.ns, b, "-c", "kafka", "--", "bash", "-c", self.broker_script()]
        res = {}

        def work(k, cmd):
            res[k] = run(cmd, timeout=75)
        th = [threading.Thread(target=work, args=(k, c)) for k, c in jobs.items()]
        for t in th:
            t.daemon = True
            t.start()
        for t in th:
            t.join(90)
        return res

    def rate(self, key, ts, v):
        if v is None:
            return None
        p = self.prev.get(key)
        self.prev[key] = (ts, v)
        if not p or ts <= p[0] or v < p[1]:
            return None
        return (v - p[1]) / (ts - p[0])

    # -------------------------------------------------------------- parsing
    def parse_events(self, text):
        ev = []
        for line in text.splitlines():
            p = line.split()
            if len(p) >= 2 and p[0].isdigit():
                ev.append((int(p[0]), p[1], p[2:]))
        phase, step, step_start, ready = "STARTING", 0, None, None
        done = stopped = False
        for t, k, a in ev:
            if k == "START" and self.started_epoch is None:
                self.started_epoch = t
            if k in ("CONSUMERS_READY", "CONSUMERS_TIMEOUT"):
                ready = k
                phase = "BASELINE"
            elif k == "STEP_START":
                step, step_start, phase = int(a[0]), t, "RUNNING"
            elif k == "PRODUCERS_DONE":
                done, phase = True, "DRAIN"
            elif k == "PRODUCERS_STOPPED":
                phase = "DRAIN-STOP"
            elif k == "STOPPED":
                stopped, phase = True, "STOPPED"
        return {"events": ev, "phase": phase, "step": step, "step_start": step_start,
                "ready": ready, "done": done, "stopped": stopped}

    def sections(self, text):
        sec, cur = {}, None
        for line in text.splitlines():
            if line.startswith("##") and line[2:].strip().split(" ")[0].isupper():
                cur = line[2:].strip()
                sec[cur] = []
            elif cur:
                sec[cur].append(line)
        return sec

    PROD_RE = re.compile(r'(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), ([\d.]+) ms avg latency, ([\d.]+) ms max latency')

    FINAL_RE = re.compile(r'([\d.]+) ms 50th, ([\d.]+) ms 95th, ([\d.]+) ms 99th, ([\d.]+) ms 99.9th')

    def parse_prod(self, lines):
        """one entry per (step, topic); several producers of a topic are combined:
        sent/rate/MB summed, avg latency weighted, max/percentiles = worst producer"""
        per = {}   # (step, topic) -> list of per-producer dicts
        for line in lines:
            parts = line.split("|", 2)
            if len(parts) < 3:
                continue
            fn, err, last = parts
            m = re.match(r'prod_(\d+)_(.+?)__p(\d+)\.log$', fn) or re.match(r'prod_(\d+)_(.+)\.log$', fn)
            if not m:
                continue
            d = {"errors": int(err) if err.isdigit() else 0, "final": "50th" in last}
            mm = self.PROD_RE.search(last)
            if mm:
                d.update(sent=int(mm.group(1)), rate=float(mm.group(2)), mb=float(mm.group(3)),
                         avg=float(mm.group(4)), max=float(mm.group(5)))
            q = self.FINAL_RE.search(last)
            if q:
                d["q"] = [float(q.group(i)) for i in range(1, 5)]
            per.setdefault((int(m.group(1)), m.group(2)), []).append(d)
        out = {}
        for k, ds in per.items():
            c = {"errors": sum(d["errors"] for d in ds), "final": all(d["final"] for d in ds), "producers": len(ds)}
            got = [d for d in ds if "sent" in d]
            if got:
                wkey = "sent" if c["final"] else "rate"
                wsum = sum(d[wkey] for d in got)
                c.update(sent=sum(d["sent"] for d in got), rate=sum(d["rate"] for d in got), mb=sum(d["mb"] for d in got),
                         avg=(sum(d["avg"] * d[wkey] for d in got) / wsum) if wsum else sum(d["avg"] for d in got) / len(got),
                         max=max(d["max"] for d in got))
            qs = [d["q"] for d in ds if "q" in d]
            if qs:
                c["q"] = [max(x[i] for x in qs) for i in range(4)]
            out[k] = c
        return out

    def parse_offsets(self, lines):
        tot = {}
        for line in lines:
            p = line.strip().rsplit(":", 2)
            if len(p) == 3 and p[0].endswith(self.sfx) and p[2].isdigit():
                tot[p[0]] = tot.get(p[0], 0) + int(p[2])
        return tot

    def parse_groups(self, lines):
        g = {}
        for line in lines:
            p = line.split()
            if len(p) < 6 or not p[0].startswith("kpt-") or not p[0].endswith("-" + self.tag):
                continue
            if not p[1].endswith(self.sfx):
                continue
            d = g.setdefault(p[0], {"committed": 0, "lag": 0, "members": set(), "known": True, "rows": []})
            cur, leo, lag = p[3], p[4], p[5]
            if cur.isdigit():
                d["committed"] += int(cur)
            else:
                d["known"] = False
            if lag.isdigit():
                d["lag"] += int(lag)
            elif leo.isdigit():
                d["known"] = False
            if len(p) >= 7 and p[6] != "-":
                d["members"].add(p[6])
            d["rows"].append((p[1], p[2], cur, leo, lag))
        return g

    # -------------------------------------------------------------- one cycle
    def step_once(self):
        ts = time.time()
        res = self.collect()
        took = time.time() - ts
        el = ts - self.t0
        self.cycle += 1
        warn = []

        # pods / roles / nodes
        pods = {}
        rc, out, err = res.get("pods", (1, "", ""))
        for line in out.splitlines():
            p = line.split()
            if len(p) >= 3:
                name = p[0]
                role = ("broker" if "-broker-" in name else "controller" if "-controller-" in name
                        else "client" if name == self.pod else "other")
                pods[name] = {"node": p[1], "phase": p[2], "restarts": int(p[3]) if len(p) > 3 and p[3].isdigit() else 0, "role": role}
        if pods:
            brokers = sorted(n for n, d in pods.items() if d["role"] == "broker" and n.startswith(self.cluster) and d["phase"] == "Running")
            knodes = sorted(set(pods[b]["node"] for b in brokers))
            if brokers:
                self.last["brokers"] = brokers
            if knodes:
                self.last["knodes"] = knodes
            for n, d in pods.items():
                if d["role"] in ("broker", "controller", "client"):
                    r0 = self.restart0.setdefault(n, d["restarts"])
                    if d["restarts"] > r0:
                        warn.append("RESTART: %s restarted %d time(s) during the run" % (n, d["restarts"] - r0))
        else:
            warn.append("oc get pod failed: %s" % (err.strip()[:100] or "no output"))
        if not self.nodes_alloc and self.last.get("knodes"):
            rc2, o2, _ = run(["oc", "get", "node"] + self.last["knodes"] + ["-o",
                             'jsonpath={range .items[*]}{.metadata.name}{" "}{.status.allocatable.cpu}{" "}{.status.allocatable.memory}{"\\n"}{end}'], 30)
            for line in o2.splitlines():
                p = line.split()
                if len(p) == 3:
                    self.nodes_alloc[p[0]] = (cpu_m(p[1]), mem_mi(p[2]))
            if self.nodes_alloc:
                with open(os.path.join(self.rd, "nodes_info.csv"), "w", newline="") as f:
                    w = csv.writer(f)
                    w.writerow(["node", "alloc_cpu_m", "alloc_mem_mi"])
                    for k, v in sorted(self.nodes_alloc.items()):
                        w.writerow([k, v[0], v[1]])
        if not self.pres and pods:
            self.pres = fetch_pod_resources(self.ns)
            if self.pres:
                with open(os.path.join(self.rd, "pods_resources.csv"), "w", newline="") as f:
                    w = csv.writer(f)
                    w.writerow(["pod", "req_cpu_m", "req_mem_mi", "lim_cpu_m", "lim_mem_mi"])
                    for k_, v_ in sorted(self.pres.items()):
                        w.writerow([k_] + ["" if x is None else "%.0f" % x for x in v_])
        if not self.last.get("brokers"):
            self.last["first_pass"] = True

        # client section
        rc, out, err = res.get("client", (1, "", ""))
        sec = self.sections(out)
        missing = [k for k in ("EVENTS", "OFFSETS", "GROUPS") if k not in sec]
        if missing:
            warn.append("client pod collection missing %s (rc=%s) %s" % ("/".join(missing), rc, err.strip()[:100]))
        st = self.parse_events("\n".join(sec.get("EVENTS", [])))
        phase, step = st["phase"], st["step"]
        if self.stop_reason and phase != "STOPPED":
            phase = "STOPPING"
        prod = self.parse_prod(sec.get("PROD", []))
        offs = self.parse_offsets(sec.get("OFFSETS", []))
        groups = self.parse_groups(sec.get("GROUPS", []))
        conserr = sum(int(l.split("|")[1]) for l in sec.get("CONSERR", []) if "|" in l and l.split("|")[1].isdigit())
        if st["ready"] == "CONSUMERS_TIMEOUT":
            warn.append("consumer groups did not all reach Stable/3 members before producers started")
        if not st["events"] and el > 60:
            warn.append("no events from start.sh yet - start.log: %s" % " / ".join(sec.get("STARTLOG", [])[-2:]))
        if sec.get("OFFSETS") and not offs:
            warn.append("kafka-get-offsets returned no %s topics: %s" % (self.sfx, (sec["OFFSETS"][-1] if sec["OFFSETS"] else "")[:100]))

        # top pods
        top = {}
        for line in res.get("top_pods", (1, "", ""))[1].splitlines():
            p = line.split()
            if len(p) >= 3:
                top[p[0]] = (cpu_m(p[1]), mem_mi(p[2]))
        for n, d in sorted(pods.items()):
            if d["role"] in ("broker", "controller", "client") or n.startswith(self.cluster):
                c, m = top.get(n, (None, None))
                self.c_pods.row([int(ts), int(el), phase, step, n, d["node"], d["role"], fmt(c, 0), fmt(m, 0), d["restarts"]])

        # per-pod avg / peak during the load phase
        if phase in ("RUNNING", "DRAIN"):
            kc_ = km_ = 0.0
            kn_ = False
            for n, d in pods.items():
                c, m = top.get(n, (None, None))
                if c is None:
                    continue
                m = m or 0.0
                s_ = self.pstat.setdefault(n, [0, 0.0, 0.0, 0.0, 0.0])
                s_[0] += 1; s_[1] += c; s_[2] = max(s_[2], c); s_[3] += m; s_[4] = max(s_[4], m)
                if d["role"] in ("broker", "controller"):
                    kc_ += c; km_ += m; kn_ = True
            if kn_:
                s_ = self.pstat.setdefault("__kafka__", [0, 0.0, 0.0, 0.0, 0.0])
                s_[0] += 1; s_[1] += kc_; s_[2] = max(s_[2], kc_); s_[3] += km_; s_[4] = max(s_[4], km_)
        # allocatable of other nodes that run perf-kafka pods (asked once per node)
        need = sorted(set(d["node"] for d in pods.values() if d.get("node") and d["node"] not in ("<none>",))
                      - set(self.nodes_alloc) - set(self.xalloc) - self.xtried)
        if need and self.nodes_alloc:
            self.xtried.update(need)
            rc3, o3, _ = run(["oc", "get", "node"] + need + ["-o",
                             'jsonpath={range .items[*]}{.metadata.name}{" "}{.status.allocatable.cpu}{" "}{.status.allocatable.memory}{"\\n"}{end}'], 30)
            for line in o3.splitlines():
                p = line.split()
                if len(p) == 3:
                    self.xalloc[p[0]] = (cpu_m(p[1]), mem_mi(p[2]))

        # top nodes (+ kafka share)
        nodes = {}
        for line in "\n".join(v[1] for k, v in res.items() if k.startswith("tn:")).splitlines():
            p = line.split()
            if len(p) >= 5:
                nodes[p[0]] = (cpu_m(p[1]), fnum(p[2].rstrip("%")), mem_mi(p[3]), fnum(p[4].rstrip("%")))
        for nd, v in sorted(nodes.items()):
            kc = sum((top.get(n, (0, 0))[0] or 0) for n, d in pods.items() if d["node"] == nd and d["role"] in ("broker", "controller"))
            km = sum((top.get(n, (0, 0))[1] or 0) for n, d in pods.items() if d["node"] == nd and d["role"] in ("broker", "controller"))
            nodes[nd] = v + (kc, km)
            self.c_nodes.row([int(ts), int(el), phase, step, nd, fmt(v[0], 0), fmt(v[1], 0), fmt(v[2], 0), fmt(v[3], 0), fmt(kc, 0), fmt(km, 0)])

        # brokers: disk + jmx
        bstat, disks = {}, {}
        for b in self.last.get("brokers", []):
            rc, out, err = res.get("b:" + b, (1, "", ""))
            dpart, _, mpart = out.partition("##METRICS")
            dl = []
            for line in dpart.splitlines()[1:]:
                p = line.split()
                if len(p) >= 6 and p[1].isdigit():
                    dl.append((p[5].rsplit("/", 1)[-1], int(p[2]), int(p[1])))
                    self.c_disk.row([int(ts), int(el), phase, step, b, p[5], p[2], p[1]])
            disks[b] = dl
            vals = broker_values(parse_prom(mpart))
            if not vals:
                warn.append("no JMX metrics from %s (port %s)" % (b, self.port))
                self.missing.add("jmx:" + b)
            d = {}
            for k in ("messagesin_total", "bytesin_total", "bytesout_total", "replicationbytesin_total",
                      "replicationbytesout_total", "isrshrinks_total", "failedproducerequests_total"):
                d[k] = self.rate((b, k), ts, vals.get("c_" + k))
            gc = self.rate((b, "gc"), ts, vals.get("c_gc_seconds"))
            cpu = self.rate((b, "cpu"), ts, vals.get("c_cpu_seconds"))
            mb = lambda x: None if x is None else x / 1048576.0
            row = {
                "msg_in_s": d["messagesin_total"], "mb_in_s": mb(d["bytesin_total"]), "mb_out_s": mb(d["bytesout_total"]),
                "repl_in": mb(d["replicationbytesin_total"]), "repl_out": mb(d["replicationbytesout_total"]),
                "urp": vals.get("urp"), "isr_s": d["isrshrinks_total"], "fail_s": d["failedproducerequests_total"],
                "p50": vals.get("lat_Produce_0.50"), "p99": vals.get("lat_Produce_0.99"),
                "fc99": vals.get("lat_FetchConsumer_0.99"), "ff99": vals.get("lat_FetchFollower_0.99"),
                "heap": mb(vals.get("heap_used")), "heapmax": mb(vals.get("heap_max")),
                "gc": None if gc is None else gc * 1000.0, "cpu": cpu,
            }
            bstat[b] = row
            self.c_brk.row([int(ts), int(el), phase, step, b] + [fmt(row[k], 3) for k in
                           ("msg_in_s", "mb_in_s", "mb_out_s", "repl_in", "repl_out", "urp", "isr_s", "fail_s",
                            "p50", "p99", "fc99", "ff99", "heap", "heapmax", "gc", "cpu")])
            if row["urp"]:
                warn.append("UNDER-REPLICATED partitions on %s: %d" % (b, row["urp"]))
            if row["fail_s"]:
                warn.append("failed produce requests on %s" % b)
            tot_u = sum(x[1] for x in dl)
            tot_s = sum(x[2] for x in dl)
            if tot_s and tot_u * 100.0 / tot_s >= self.disk_lim + 10 and not self.stop_reason:
                self.stop_reason = "disk %s at %.1f%% (auto-stop limit %d%%)" % (b, tot_u * 100.0 / tot_s, self.disk_lim + 10)

        # topics
        trows = {}
        splan = self.plan.get(step, {})
        for t in sorted(self.cat_of):
            orate = self.rate(("off", t), ts, offs.get(t))
            pr = prod.get((step, t), {}) if step else {}
            tgt = float(splan[t]["msg_s"]) if (t in splan and phase == "RUNNING") else 0.0
            trows[t] = {"tgt": tgt, "orate": orate, "pr": pr}
            self.c_top.row([int(ts), int(el), phase, step, self.cat_of[t], t, fmt(tgt, 0), fmt(orate, 2),
                            fmt(pr.get("rate"), 2), fmt(pr.get("mb"), 3), fmt(pr.get("avg"), 1), fmt(pr.get("max"), 1),
                            pr.get("errors", 0), offs.get(t, "")])
        perr = sum(d.get("errors", 0) for d in prod.values())
        if perr:
            warn.append("producer error lines in logs: %d" % perr)
        if conserr:
            warn.append("consumer error lines in logs: %d" % conserr)

        # groups
        grows = {}
        for g, d in sorted(groups.items()):
            cr = self.rate(("grp", g), ts, d["committed"] if d["known"] else None)
            grows[g] = {"members": len(d["members"]), "lag": d["lag"], "cr": cr, "known": d["known"]}
            self.c_grp.row([int(ts), int(el), phase, step, g, len(d["members"]), d["committed"], d["lag"], fmt(cr, 2)])
            if phase in ("RUNNING", "DRAIN") and len(d["members"]) < 3:
                warn.append("group %s has %d of 3 consumers" % (g, len(d["members"])))
        for f in (self.c_pods, self.c_nodes, self.c_disk, self.c_brk, self.c_top, self.c_grp):
            f.flush()

        self.view = {"ts": ts, "el": el, "took": took, "phase": phase, "step": step, "st": st, "pods": pods, "top": top,
                     "nodes": nodes, "bstat": bstat, "disks": disks, "trows": trows, "grows": grows, "prod": prod}
        self.warn = warn
        return phase, grows

    # -------------------------------------------------------------- screen
    # ---- colours (off with NO_COLOR=1 or COLOR="0" in kpt.conf)
    def k(self, text, *codes):
        if not self.color or not codes:
            return text
        return "\033[%sm%s\033[0m" % (";".join(codes), text)

    def lvl(self, text, v, warn, bad, high_is_bad=True):
        """green / yellow / red by threshold"""
        if v is None:
            return self.k(text, "90")
        if not high_is_bad:
            v, warn, bad = -v, -warn, -bad
        return self.k(text, "31", "1") if v >= bad else self.k(text, "33") if v >= warn else self.k(text, "32")

    BADGE = {"STARTING": ("30;43", " STARTING "), "BASELINE": ("30;43", " STARTING "), "RUNNING": ("30;42", " LOAD RUNNING "),
             "DRAIN": ("30;46", " DRAINING "), "DRAIN-STOP": ("30;46", " DRAINING (stop) "), "STOPPING": ("97;41", " STOPPING "),
             "STOPPED": ("97;41", " STOPPED ")}
    BANNER = {"STARTING": ("33", "STARTING - 27 consumers joining 9 groups, producers not sending yet"),
              "BASELINE": ("33", "STARTING - consumer groups Stable, producers starting now"),
              "RUNNING": ("32;1", "LOAD RUNNING - producers sending at target rate, consumers reading"),
              "DRAIN": ("36;1", "DRAINING - producers finished, waiting for consumers to read the rest (lag -> 0)"),
              "DRAIN-STOP": ("36;1", "DRAINING - producers stopped, waiting for consumers before stopping them"),
              "STOPPING": ("31;1", "STOPPING - test is being stopped"), "STOPPED": ("31;1", "STOPPED")}

    def draw(self):
        v = self.view
        st = v["st"]
        k, lvl = self.k, self.lvl
        L = []
        bar = k("-" * 118, "90")
        hd = lambda t: k(t, "36", "1")
        step, phase = v["step"], v["phase"]
        now_ep = int(time.time())
        rate = self.eff[step - 1] if 0 < step <= len(self.eff) else 0
        s_el = (now_ep - st["step_start"]) if st["step_start"] else None
        tot_s = self.nstep * self.mins * 60
        done_s = ((step - 1) * self.mins * 60 + (s_el or 0)) if step else 0
        bc, bt = self.BADGE.get(phase, ("97;44", " %s " % phase))
        pct = min(100.0, done_s * 100.0 / tot_s) if tot_s else 0
        nb = int(pct / 100.0 * 30)
        prog = k("#" * nb, "32") + k("." * (30 - nb), "90")
        L.append("%s %s  %s  step %d/%d  target %s msg/s   step %s/%s   load %s/%s [%s] %3.0f%%   %s  cycle %d (%.0fs)" % (
            k("KAFKA PT", "1"), self.env["RUN"], k(bt, bc, "1"), step, self.nstep, k(str(rate), "1"), hms(s_el), hms(self.mins * 60),
            hms(done_s), hms(tot_s), prog, pct, time.strftime("%H:%M:%S"), self.cycle, v["took"]))
        bn = self.BANNER.get(phase)
        if bn:
            L.append(k(">> " + bn[1], bn[0]))
        # load summary
        tgt = sum(r["tgt"] for r in v["trows"].values())
        tgt_mb = sum(r["tgt"] * float(self.plan[step][t]["size_kb"]) / 1024.0 for t, r in v["trows"].items()
                     if step in self.plan and t in self.plan[step])
        orate = sum(r["orate"] or 0 for r in v["trows"].values())
        bin_ = sum(b["msg_in_s"] or 0 for b in v["bstat"].values())
        bmb = sum(b["mb_in_s"] or 0 for b in v["bstat"].values())
        bout = sum(b["mb_out_s"] or 0 for b in v["bstat"].values())
        cons = sum(g["cr"] or 0 for g in v["grows"].values())
        lag = sum(g["lag"] for g in v["grows"].values())
        perr = sum(d.get("errors", 0) for d in v["prod"].values())
        ok = (orate / tgt * 100.0) if tgt else None
        L.append(bar)
        L.append("%s  target %s msg/s %s MB/s | produced %s msg/s | brokers in %s msg/s %s MB/s, out %s MB/s | consumed %s msg/s | lag %s | prod errors %s" % (
            hd("LOAD"), k(fmt(tgt, 0), "1"), fmt(tgt_mb, 2), lvl(fmt(orate, 0), ok, 95, 80, high_is_bad=False) if tgt else fmt(orate, 0),
            fmt(bin_, 0), fmt(bmb, 2), fmt(bout, 2), k(fmt(cons, 0), "32") if cons else fmt(cons, 0),
            lvl(str(lag), lag, max(2000, tgt * 5), max(10000, tgt * 30)), lvl(str(perr), perr, 1, 1)))
        # producers by category
        L.append(bar)
        L.append(hd("%-12s %6s %10s %10s %10s %9s %9s %9s %6s" % ("CATEGORY", "TOPICS", "TARGET/s", "PRODUCED/s", "PROD-LOG/s", "MB/s", "AVG ms", "MAX ms", "ERR")))
        for c in self.cats:
            ts_ = [t for t in v["trows"] if self.cat_of[t] == c]
            tg = sum(v["trows"][t]["tgt"] for t in ts_)
            orr = sum(v["trows"][t]["orate"] or 0 for t in ts_)
            pl = [v["trows"][t]["pr"] for t in ts_ if v["trows"][t]["pr"].get("rate") is not None]
            lr = sum(p["rate"] for p in pl) if pl else None
            mb = sum(p["mb"] for p in pl) if pl else None
            avg = (sum(p["avg"] for p in pl) / len(pl)) if pl else None
            mx = max(p["max"] for p in pl) if pl else None
            er = sum(v["trows"][t]["pr"].get("errors", 0) for t in ts_)
            pc = (orr / tg * 100.0) if tg else None
            L.append("%-12s %6d %10s %s %10s %9s %s %s %s" % (
                c, len(ts_), fmt(tg, 0), lvl("%10s" % fmt(orr, 1), pc, 95, 80, high_is_bad=False) if tg else "%10s" % fmt(orr, 1),
                fmt(lr, 1), fmt(mb, 2), lvl("%9s" % fmt(avg, 1), avg, 100, 1000), lvl("%9s" % fmt(mx, 0), mx, 1000, 5000),
                lvl("%6d" % er, er, 1, 1)))
        # brokers
        L.append(bar)
        L.append(hd("%-28s %-11s %8s %7s %7s %6s %7s %7s %4s %5s %8s %6s %6s %8s" % (
            "BROKER", "NODE", "MSGIN/s", "MBin/s", "MBout/s", "CPU", "PRODp99", "FETCHp99", "URP", "ISR-", "HEAP MB", "GCms/s", "POD-CPU", "POD-MEM")))
        for b in sorted(v["bstat"]):
            r = v["bstat"][b]
            c, m = v["top"].get(b, (None, None))
            L.append("%-28s %-11s %8s %7s %7s %6s %s %7s %s %s %8s %6s %6s %8s" % (
                b[-28:], short(v["pods"].get(b, {}).get("node")), fmt(r["msg_in_s"], 0), fmt(r["mb_in_s"], 2), fmt(r["mb_out_s"], 2),
                fmt(r["cpu"], 2), lvl("%7s" % fmt(r["p99"], 1), r["p99"], 200, 1000), fmt(r["fc99"], 0),
                lvl("%4s" % fmt(r["urp"], 0), r["urp"], 1, 1), lvl("%5s" % fmt(r["isr_s"], 2), r["isr_s"], 0.01, 0.01),
                fmt(r["heap"], 0), fmt(r["gc"], 1), fmt(None if c is None else c / 1000.0, 2), fmt(m, 0) + "Mi"))
        ctl = sorted(n for n, d in v["pods"].items() if d["role"] == "controller")
        if ctl:
            parts = []
            for n in ctl:
                c, m = v["top"].get(n, (None, None))
                parts.append("ctl-%s@%s cpu %s mem %sMi" % (n.rsplit("-", 1)[-1], short(v["pods"][n]["node"]),
                                                            fmt(None if c is None else c / 1000.0, 2), fmt(m, 0)))
            L.append(k("controllers: ", "36") + "   ".join(parts))
        # limits + Kafka total vs the 3 nodes
        def rl(pod):
            r_ = self.pres.get(pod)
            if not r_:
                return "?"
            q = lambda c_, m_: "%s cpu/%s mem" % ("-" if c_ is None else "%.2f" % (c_ / 1000.0), "-" if m_ is None else "%.1fGi" % (m_ / 1024.0))
            return "req %s, lim %s" % (q(r_[0], r_[1]), q(r_[2], r_[3]))
        bks = sorted(v["bstat"])
        hmax = [v["bstat"][b]["heapmax"] for b in bks if v["bstat"][b]["heapmax"]]
        if bks:
            L.append("%s brokers %s | heap max %s GiB   controllers %s" % (
                k("LIMITS  ", "36"), rl(bks[0]), fmt(max(hmax) / 1024.0 if hmax else None, 1), rl(ctl[0]) if ctl else "?")
                + k("   (- = not set: pod can use up to its node)", "90"))
        kp = [n for n, d in v["pods"].items() if d["role"] in ("broker", "controller")]
        kc = sum((v["top"].get(n, (0, 0))[0] or 0) for n in kp) / 1000.0
        km = sum((v["top"].get(n, (0, 0))[1] or 0) for n in kp) / 1024.0
        ac = sum((self.nodes_alloc.get(n, (0, 0))[0] or 0) for n in v["nodes"]) / 1000.0
        am = sum((self.nodes_alloc.get(n, (0, 0))[1] or 0) for n in v["nodes"]) / 1024.0
        if kp:
            L.append("%s cpu %s of %s cores (%s)   mem %s of %s GiB (%s)   = 3 brokers + 3 controllers vs 3 Kafka nodes allocatable" % (
                k("KAFKA PODS TOTAL", "36", "1"), k("%.2f" % kc, "1"), fmt(ac, 1), lvl("%.1f%%" % (kc * 100 / ac) if ac else "-", kc * 100 / ac if ac else None, 70, 85),
                k("%.1f" % km, "1"), fmt(am, 1), lvl("%.1f%%" % (km * 100 / am) if am else "-", km * 100 / am if am else None, 80, 90)))
        # perf-kafka pods: now / avg / peak (load phase) / allocatable, in cores and GiB
        L.append(bar)
        L.append(hd("%-34s %-14s %6s %6s %6s %6s | %6s %6s %6s %6s" % ("PERF-KAFKA PODS", "NODE", "CPU", "avg", "peak", "alloc", "MEM GiB", "avg", "peak", "alloc"))
                 + k("  (avg/peak since load start; alloc = limit, else node)", "90"))
        order = {"broker": 0, "controller": 1, "client": 3}
        def pal(n_, d_):
            r_ = self.pres.get(n_) or (None, None, None, None)
            na = self.nodes_alloc.get(d_["node"]) or self.xalloc.get(d_["node"]) or (None, None)
            c_ = r_[2] if r_[2] else na[0]
            m_ = r_[3] if r_[3] else na[1]
            return (c_ / 1000.0 if c_ else None), (m_ / 1024.0 if m_ else None)
        def prow(label, node, cur, st_, alc):
            c, m = cur
            av = (st_[1] / st_[0] / 1000.0, st_[3] / st_[0] / 1024.0) if st_ and st_[0] else (None, None)
            pk = (st_[2] / 1000.0, st_[4] / 1024.0) if st_ and st_[0] else (None, None)
            cpct = c * 100.0 / alc[0] if (c is not None and alc[0]) else None
            mpct = m * 100.0 / alc[1] if (m is not None and alc[1]) else None
            return "%-34s %-14s %s %6s %6s %6s | %s %6s %6s %6s" % (
                label[:34], node, lvl("%6s" % fmt(c, 2), cpct, 70, 90), fmt(av[0], 2), fmt(pk[0], 2), fmt(alc[0], 1),
                lvl("%6s" % fmt(m, 1), mpct, 75, 90), fmt(av[1], 1), fmt(pk[1], 1), fmt(alc[1], 1))
        for n_ in sorted(v["pods"], key=lambda x: (order.get(v["pods"][x]["role"], 2), x)):
            d_ = v["pods"][n_]
            cm_ = v["top"].get(n_)
            cur = ((cm_[0] / 1000.0 if cm_ and cm_[0] is not None else None), (cm_[1] / 1024.0 if cm_ and cm_[1] is not None else None))
            lab = n_[len(self.cluster) + 1:] if n_.startswith(self.cluster + "-") else n_
            L.append(prow(lab, short(d_["node"]), cur, self.pstat.get(n_), pal(n_, d_)))
        if kp:
            L.append(k(prow("TOTAL Kafka (3 brokers + 3 ctl)", "3 nodes", (kc, km), self.pstat.get("__kafka__"), (ac or None, am or None)), "1"))
        # nodes
        L.append(bar)
        L.append(hd("%-14s %18s %6s %10s %8s %20s %6s %10s %8s" % ("KAFKA NODE", "CPU used/alloc", "CPU%", "free cores", "KAFKA", "MEM used/alloc GiB", "MEM%", "free GiB", "KAFKA"))
                 + k("  (node = everything on it incl. app pods)", "90"))
        T = [0.0] * 6
        for nd in sorted(v["nodes"]):
            n = v["nodes"][nd]
            alc, alm = self.nodes_alloc.get(nd, (None, None))
            uc, um = (n[0] or 0) / 1000.0, (n[2] or 0) / 1024.0
            ac_, am_ = (alc / 1000.0 if alc else None), (alm / 1024.0 if alm else None)
            for i_, x_ in enumerate((uc, ac_ or 0, (n[4] or 0) / 1000.0, um, am_ or 0, (n[5] or 0) / 1024.0)):
                T[i_] += x_
            L.append("%-14s %18s %s %10s %8s %20s %s %10s %8s" % (
                short(nd), "%s / %s" % (fmt(uc, 2), fmt(ac_, 1)), lvl("%6s" % fmt(n[1], 0), n[1], 70, 85), fmt(ac_ - uc if ac_ else None, 2),
                fmt((n[4] or 0) / 1000.0, 2), "%s / %s" % (fmt(um, 1), fmt(am_, 1)), lvl("%6s" % fmt(n[3], 0), n[3], 80, 90),
                fmt(am_ - um if am_ else None, 1), fmt((n[5] or 0) / 1024.0, 1)))
        if v["nodes"]:
            cp_ = T[0] * 100 / T[1] if T[1] else None
            mp_ = T[3] * 100 / T[4] if T[4] else None
            L.append(k("%-14s" % "TOTAL", "1") + " %18s %s %10s %8s %20s %s %10s %8s" % (
                "%s / %s" % (fmt(T[0], 2), fmt(T[1], 1)), lvl("%6s" % fmt(cp_, 0), cp_, 70, 85), fmt(T[1] - T[0], 2), fmt(T[2], 2),
                "%s / %s" % (fmt(T[3], 1), fmt(T[4], 1)), lvl("%6s" % fmt(mp_, 0), mp_, 80, 90), fmt(T[4] - T[3], 1), fmt(T[5], 1)))
        # disks
        L.append(bar)
        L.append(hd("%-28s %22s %22s %8s %12s %16s" % ("BROKER DISK", "data-0 used/size GB", "data-1 used/size GB", "TOTAL%", "GROWTH MB/m", "TO %d%% AT RATE" % self.disk_lim)))
        for b in sorted(v["disks"]):
            dl = v["disks"][b]
            cells = []
            for name in ("data-0", "data-1"):
                x = [d for d in dl if d[0] == name]
                cells.append("%s / %s" % (fmt(x[0][1] / 1048576.0, 2), fmt(x[0][2] / 1048576.0, 0)) if x else "-")
            tu = sum(d[1] for d in dl)
            tsz = sum(d[2] for d in dl)
            g = self.rate(("disk", b), v["ts"], float(tu))
            gm = None if g is None else g * 60 / 1024.0
            eta = None
            if g and g > 0 and tsz:
                eta = (tsz * self.disk_lim / 100.0 - tu) / g
            tp = tu * 100.0 / tsz if tsz else None
            L.append("%-28s %22s %22s %s %12s %16s" % (b[-28:], cells[0], cells[1], lvl("%8s" % fmt(tp, 2), tp, 60, self.disk_lim), fmt(gm, 1),
                                                     hms(eta) if eta is not None and eta < 360000 else "-"))
        # groups
        L.append(bar)
        L.append(hd("%-34s %8s %12s %12s" % ("CONSUMER GROUP", "MEMBERS", "CONSUMED/s", "LAG")))
        for g in sorted(v["grows"]):
            r = v["grows"][g]
            L.append("%-34s %s %12s %s" % (g, lvl("%8d" % r["members"], r["members"], 2.5, 1.5, high_is_bad=False),
                                         fmt(r["cr"], 1), lvl("%12s" % (str(r["lag"]) if r["known"] else "-"), r["lag"] if r["known"] else None, 2000, 10000)))
        if not v["grows"]:
            L.append(k("  (no kpt groups yet)", "90"))
        cl = v["top"].get(self.pod)
        if cl:
            cc, cm = (cl[0] or 0) / 1000.0, (cl[1] or 0) / 1024.0
            pr = self.pres.get(self.pod) or (None, None, None, None)
            lc = (pr[2] or 12000) / 1000.0
            lm = (pr[3] or 24576) / 1024.0
            L.append("%s %s: cpu %s cores (limit %g), mem %s GiB (limit %g)" % (
                hd("CLIENT POD"), self.pod, lvl("%.2f" % cc, cc, lc * 0.85, lc * 0.97), lc,
                lvl("%.1f" % cm, cm, lm * 0.75, lm * 0.9), lm))
        L.append(bar)
        if self.stop_reason:
            L.append(k("AUTO-STOP: " + self.stop_reason, "31", "1"))
        for w in self.warn[:8]:
            L.append(k("WARNING: " + w, "31", "1"))
        if phase == "DRAIN":
            L.append(k("producers done - waiting for consumers to drain (lag 0 twice, max %ds)" % self.drain_max, "36"))
        if not self.bg:
            L.append(k("Ctrl+C = menu (stop test / detach / continue)    data: %s" % self.rd, "90"))
        else:
            L.append(k("background monitor (safe if SSH drops)    data: %s" % self.rd, "90"))
        frame = "\n".join(L) + "\n"
        # always keep the latest frame in screen.txt (read by ./kpt-run.sh --watch)
        try:
            tmp = os.path.join(self.rd, ".screen.tmp")
            with open(tmp, "w") as f:
                f.write(frame)
            os.replace(tmp, os.path.join(self.rd, "screen.txt"))
        except OSError:
            pass
        if not self.bg:
            sys.stdout.write("\033[2J\033[H" + frame)
            sys.stdout.flush()

    # -------------------------------------------------------------- finish
    def finish(self, reason):
        print("\nfinishing (%s) ..." % reason)
        tag = reason.split(":")[0].replace(" ", "_")
        if reason != "complete" and not self.view["st"]["stopped"]:
            # stop producers first, let consumers drain (lag 0 twice, max 60 s), then stop consumers
            run(["oc", "exec", "-n", self.ns, self.pod, "-c", "client", "--", "bash", self.pr + "/stop.sh", tag, "prod"], 60)
            t_end, zero = time.time() + 60, 0
            while time.time() < t_end:
                time.sleep(5)
                try:
                    phase, grows = self.step_once()
                    self.draw()
                except Exception as e:
                    print("drain check failed: %s" % e)
                    break
                known = grows and all(g["known"] for g in grows.values())
                zero = zero + 1 if (known and sum(g["lag"] for g in grows.values()) == 0) else 0
                print("draining after stop: lag %d" % sum(g["lag"] for g in grows.values()))
                if zero >= 2:
                    break
        run(["oc", "exec", "-n", self.ns, self.pod, "-c", "client", "--", "bash", self.pr + "/stop.sh", tag, "all"], 60)
        # final pull: events, offsets, producer finals, group describe
        scr = r'''R=%(pr)s; B=%(bin)s; BOOT=%(boot)s
echo "##EVENTS"; cat $R/events.log 2>/dev/null
echo "##OFFSTART"; cat $R/offsets_start.txt 2>/dev/null
echo "##OFFEND"; cat $R/offsets_end.txt 2>/dev/null
for f in $R/offsets_step_*.txt; do [ -f "$f" ] || continue; echo "##OFFSTEP ${f##*/}"; cat "$f"; done
echo "##OFFNOW"; $B/kafka-get-offsets.sh --bootstrap-server $BOOT --topic '.*%(sfx)s$' 2>&1
echo "##PROD"
for f in $R/prod_*.log; do
  [ -f "$f" ] || continue
  e=0; last=""
  while IFS= read -r l; do
    case "$l" in *Exception*|*ERROR*) e=$((e+1));; esac
    case "$l" in *"records sent"*) last="$l";; esac
  done < "$f"
  echo "${f##*/}|$e|$last"
done
echo "##GROUPS"
$B/kafka-consumer-groups.sh --bootstrap-server $BOOT --describe --all-groups 2>&1 | while IFS= read -r l; do
  case "$l" in kpt-*|GROUP*|*Exception*|*ERROR*) echo "$l";; esac
done
echo "##END"
''' % {"pr": self.pr, "bin": self.bin, "boot": self.boot, "sfx": self.sfx}
        rc, out, err = run(["oc", "exec", "-n", self.ns, self.pod, "-c", "client", "--", "bash", "-c", scr], 120)
        sec = self.sections(out)
        with open(os.path.join(self.rd, "events.log"), "w") as f:
            f.write("\n".join(sec.get("EVENTS", [])) + "\n")
        for k, fn in (("OFFSTART", "offsets_start.txt"), ("OFFEND", "offsets_end.txt"), ("OFFNOW", "offsets_final.txt")):
            with open(os.path.join(self.rd, fn), "w") as f:
                f.write("\n".join(sec.get(k, [])) + "\n")
        for k in sec:
            if k.startswith("OFFSTEP "):
                with open(os.path.join(self.rd, k.split(" ", 1)[1]), "w") as f:
                    f.write("\n".join(sec[k]) + "\n")
        with open(os.path.join(self.rd, "groups_final.txt"), "w") as f:
            f.write("\n".join(l for l in sec.get("GROUPS", []) if l.startswith("GROUP") or l.split()[:1] and l.split()[0].endswith("-" + self.tag)) + "\n")
        prod = self.parse_prod(sec.get("PROD", []))
        with open(os.path.join(self.rd, "producers_final.csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["step", "category", "topic", "producers", "planned_records", "sent", "rate", "mb_s", "avg_ms", "max_ms",
                        "p50_ms", "p95_ms", "p99_ms", "p999_ms", "errors", "finished"])
            for s in sorted(self.plan):
                for t in sorted(self.plan[s]):
                    d = prod.get((s, t), {})
                    q = ["%.0f" % x for x in d["q"]] if "q" in d else ["", "", "", ""]
                    w.writerow([s, self.cat_of[t], t, d.get("producers", self.plan[s][t].get("producers", "1")),
                                self.plan[s][t]["records"], d.get("sent", ""), fmt(d.get("rate"), 1),
                                fmt(d.get("mb"), 3) if "mb" in d else "", fmt(d.get("avg"), 2) if "avg" in d else "",
                                d.get("max", ""), q[0], q[1], q[2], q[3],
                                d.get("errors", ""), "yes" if d.get("final") else "no"])
        with open(os.path.join(self.rd, "monitor.done"), "w") as f:
            f.write("%d %s\n" % (int(time.time()), reason))
        print("data saved in %s" % self.rd)

    # -------------------------------------------------------------- loop
    def loop(self):
        print("kpt-monitor %s - first collection ..." % VERSION)
        while True:
            try:
                t1 = time.time()
                phase, grows = self.step_once()
                self.draw()
                if self.stop_reason:
                    self.finish("auto-stop: " + self.stop_reason)
                    return 0
                if phase == "STOPPED":
                    self.finish("stopped")
                    return 0
                if phase == "DRAIN":
                    if self.drain_t is None:
                        self.drain_t = time.time()
                    lag_known = grows and all(g["known"] for g in grows.values())
                    tot_lag = sum(g["lag"] for g in grows.values())
                    self.zero_lag = self.zero_lag + 1 if (lag_known and tot_lag == 0) else 0
                    if self.zero_lag >= 2:
                        self.finish("complete")
                        return 0
                    if time.time() - self.drain_t > self.drain_max:
                        self.finish("complete")
                        return 0
                sl = self.interval - (time.time() - t1)
                if sl > 0:
                    time.sleep(sl)
            except KeyboardInterrupt:
                try:
                    a = input("\n[s] stop test + report   [d] detach (test keeps running)   [c] continue : ").strip().lower()
                except (KeyboardInterrupt, EOFError):
                    a = "c"
                if a == "s":
                    self.finish("stopped by user")
                    return 0
                if a == "d":
                    print("detached. re-open: ./kpt-run.sh --attach %s" % self.env["RUN"])
                    return 2


def main():
    if len(sys.argv) < 2 or not os.path.isfile(os.path.join(sys.argv[1], "run.env")):
        print("usage: python3 kpt-monitor.py runs/<RUN>")
        return 1
    if os.path.exists(os.path.join(sys.argv[1], "monitor.done")):
        print("run already finished (monitor.done present) - report: ./kpt-run.sh --report")
        return 0
    return Monitor(os.path.abspath(sys.argv[1])).loop()


if __name__ == "__main__":
    sys.exit(main())
