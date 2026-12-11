#!/usr/bin/env python3
# kpt-report.py - build the HTML report of a Kafka PT run (Python 3.6+)
#   python3 kpt-report.py runs/<RUN>
# Output: runs/<RUN>/report.html (self-contained, no internet needed) + summary_steps.csv
import csv
import html
import os
import sys
import time
from collections import OrderedDict, defaultdict

VERSION = "2026-12-10.4"
COLORS = ["#2563eb", "#dc2626", "#16a34a", "#d97706", "#7c3aed", "#0891b2", "#db2777", "#4b5563"]


def load_env(path):
    env = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"')
    return env


def rcsv(rd, name):
    p = os.path.join(rd, name)
    if not os.path.exists(p):
        return []
    with open(p) as f:
        return list(csv.DictReader(f))


def fl(x):
    try:
        if x is None or x == "" or x == "-":
            return None
        return float(x)
    except ValueError:
        return None


def avg(v):
    v = [x for x in v if x is not None]
    return sum(v) / len(v) if v else None


def peak(v):
    v = [x for x in v if x is not None]
    return max(v) if v else None


def f(v, d=1, unit=""):
    if v is None:
        return "-"
    return ("{:,.%df}" % d).format(v) + unit


def esc(s):
    return html.escape(str(s))


def read_offsets(rd, name):
    """topic -> {partition: offset}"""
    out = defaultdict(dict)
    p = os.path.join(rd, name)
    if not os.path.exists(p):
        return out
    for line in open(p):
        x = line.strip().rsplit(":", 2)
        if len(x) == 3 and x[1].isdigit() and x[2].isdigit():
            out[x[0]][int(x[1])] = int(x[2])
    return out


def read_groups(rd, tag, sfx):
    """topic -> {partition: committed or None}, group of topic"""
    com, grp = defaultdict(dict), {}
    p = os.path.join(rd, "groups_final.txt")
    if not os.path.exists(p):
        return com, grp
    for line in open(p):
        x = line.split()
        if len(x) >= 6 and x[0].endswith("-" + tag) and x[1].endswith(sfx) and x[2].isdigit():
            com[x[1]][int(x[2])] = int(x[3]) if x[3].isdigit() else None
            grp[x[1]] = x[0]
    return com, grp


def svg_chart(title, series, ylab, marks, w=920, h=270):
    """series: list of (name, [(x_min, y)]) ; marks: list of (x_min, label)"""
    pts = [p for _, s in series for p in s if p[1] is not None]
    if not pts:
        return '<div class="chart"><h4>%s</h4><p class="muted">no data</p></div>' % esc(title)
    L, R, T, B = 62, 16, 28, 40
    xs = [p[0] for p in pts]
    x0, x1 = min(xs), max(xs)
    if x1 <= x0:
        x1 = x0 + 1
    y1 = max(p[1] for p in pts)
    y0 = min(0.0, min(p[1] for p in pts))
    if y1 <= y0:
        y1 = y0 + 1
    y1 *= 1.08
    sx = lambda x: L + (x - x0) / (x1 - x0) * (w - L - R)
    sy = lambda y: h - B - (y - y0) / (y1 - y0) * (h - T - B)
    o = ['<div class="chart"><h4>%s</h4><svg viewBox="0 0 %d %d" width="100%%" role="img">' % (esc(title), w, h)]
    for i in range(5):
        yv = y0 + (y1 - y0) * i / 4.0
        yy = sy(yv)
        o.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" stroke="#e5e7eb"/>' % (L, w - R, yy, yy))
        o.append('<text x="%d" y="%.1f" font-size="11" text-anchor="end" fill="#6b7280">%s</text>' % (L - 6, yy + 4, f(yv, 2 if y1 < 10 else 0)))
    for i in range(6):
        xv = x0 + (x1 - x0) * i / 5.0
        o.append('<text x="%.1f" y="%d" font-size="11" text-anchor="middle" fill="#6b7280">%s</text>' % (sx(xv), h - B + 16, f(xv, 1)))
    o.append('<text x="%d" y="%d" font-size="11" fill="#6b7280">minutes</text>' % (w - R - 50, h - 6))
    o.append('<text x="12" y="%d" font-size="11" fill="#6b7280" transform="rotate(-90 12 %d)">%s</text>' % (h // 2 + 30, h // 2 + 30, esc(ylab)))
    for xm, lab in marks:
        if x0 <= xm <= x1:
            o.append('<line x1="%.1f" x2="%.1f" y1="%d" y2="%d" stroke="#9ca3af" stroke-dasharray="4 3"/>' % (sx(xm), sx(xm), T, h - B))
            o.append('<text x="%.1f" y="%d" font-size="10" fill="#374151">%s</text>' % (sx(xm) + 3, T + 10, esc(lab)))
    lx = L
    for i, (name, s) in enumerate(series):
        c = COLORS[i % len(COLORS)]
        seg, segs = [], []
        for x, y in s:
            if y is None:
                if seg:
                    segs.append(seg)
                seg = []
            else:
                seg.append("%.1f,%.1f" % (sx(x), sy(y)))
        if seg:
            segs.append(seg)
        for sg in segs:
            if len(sg) == 1:
                a, b = sg[0].split(",")
                o.append('<circle cx="%s" cy="%s" r="2.5" fill="%s"/>' % (a, b, c))
            else:
                o.append('<polyline fill="none" stroke="%s" stroke-width="1.8" points="%s"/>' % (c, " ".join(sg)))
        o.append('<rect x="%d" y="8" width="10" height="10" fill="%s"/><text x="%d" y="17" font-size="11">%s</text>' % (lx, c, lx + 14, esc(name)))
        lx += 22 + 7 * len(name)
    o.append("</svg></div>")
    return "".join(o)


def main():
    if len(sys.argv) < 2 or not os.path.isfile(os.path.join(sys.argv[1], "run.env")):
        print("usage: python3 kpt-report.py runs/<RUN>")
        return 1
    rd = os.path.abspath(sys.argv[1])
    env = load_env(os.path.join(rd, "run.env"))
    conf_p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "kpt.conf")
    conf = load_env(conf_p) if os.path.exists(conf_p) else {}
    author = conf.get("REPORT_AUTHOR", "Saadi M Muzzammil")
    role = conf.get("REPORT_ROLE", "Sr. Kafka Administrator")
    # step start/end times from the pod's events.log
    ev_start, ev_end = {}, {}
    if os.path.exists(os.path.join(rd, "events.log")):
        for line in open(os.path.join(rd, "events.log")):
            x = line.split()
            if len(x) >= 3 and x[0].isdigit() and x[1] in ("STEP_START", "STEP_END") and x[2].isdigit():
                (ev_start if x[1] == "STEP_START" else ev_end)[int(x[2])] = int(x[0])
    sfx, tag = env["SUFFIX"], env["TAG"]
    nstep, mins = int(env["NSTEP"]), int(env["MINS"])
    eff = [int(x) for x in env["EFF_RATES"].split()]
    req = [int(x) for x in env["RATES"].split()]

    plan = defaultdict(dict)
    cat_of, size_of = {}, {}
    for r in rcsv(rd, "plan.csv"):
        plan[int(r["step"])][r["topic"]] = r
        cat_of[r["topic"]] = r["category"]
        size_of[r["topic"]] = float(r["size_kb"])
    cats = list(OrderedDict.fromkeys(cat_of[t] for t in plan[1])) if plan else []

    S_pods, S_nodes, S_disk = rcsv(rd, "samples_pods.csv"), rcsv(rd, "samples_nodes.csv"), rcsv(rd, "samples_disk.csv")
    S_brk, S_top, S_grp = rcsv(rd, "samples_broker.csv"), rcsv(rd, "samples_topics.csv"), rcsv(rd, "samples_groups.csv")
    PF = rcsv(rd, "producers_final.csv")
    prod_per_cat = OrderedDict()
    for r in rcsv(rd, "plan.csv"):
        if r["step"] == "1":
            prod_per_cat.setdefault(r["category"], r.get("producers") or "1")
    NI = rcsv(rd, "nodes_info.csv")
    alloc_cpu = sum(fl(r["alloc_cpu_m"]) or 0 for r in NI) / 1000.0 or None
    alloc_mem = sum(fl(r["alloc_mem_mi"]) or 0 for r in NI) / 1024.0 or None
    done = open(os.path.join(rd, "monitor.done")).read().split(" ", 1)[1].strip() if os.path.exists(os.path.join(rd, "monitor.done")) else "monitor not finished"

    all_ts = sorted(set(int(r["ts"]) for r in S_top + S_pods))
    t_first = all_ts[0] if all_ts else 0
    xm = lambda ts: (int(ts) - t_first) / 60.0

    def in_step(rows, s):
        return [r for r in rows if r["phase"] == "RUNNING" and r["step"] == str(s)]

    def steady(rows):
        ts = sorted(set(int(r["ts"]) for r in rows))
        if len(ts) >= 3:
            ts = ts[1:]          # drop the first (ramp-up) sample of the step
        keep = set(ts)
        return [r for r in rows if int(r["ts"]) in keep]

    def by_ts(rows, fn):
        d = defaultdict(list)
        for r in rows:
            d[int(r["ts"])].append(r)
        return OrderedDict((t, fn(d[t])) for t in sorted(d))

    # ------------------------------------------------------------ per step stats
    steps = []
    for s in range(1, nstep + 1):
        st = {"step": s, "req": req[s - 1] if s - 1 < len(req) else None, "eff": eff[s - 1] if s - 1 < len(eff) else None}
        st["eff_mb"] = sum(float(r["msg_s"]) * float(r["size_kb"]) for r in plan[s].values()) / 1024.0 if plan[s] else None
        tp = steady(in_step(S_top, s))
        st["samples"] = len(set(r["ts"] for r in tp))
        prod_ts = by_ts(tp, lambda rs: sum(fl(r["offset_msg_s"]) or 0 for r in rs) if any(fl(r["offset_msg_s"]) is not None for r in rs) else None)
        prod_mb = by_ts(tp, lambda rs: sum((fl(r["offset_msg_s"]) or 0) * size_of.get(r["topic"], 0) for r in rs) / 1024.0
                        if any(fl(r["offset_msg_s"]) is not None for r in rs) else None)
        st["ach"] = avg(prod_ts.values())
        st["ach_mb"] = avg(prod_mb.values())
        st["ach_src"] = "15 s samples"
        o0 = read_offsets(rd, "offsets_start.txt" if s == 1 else "offsets_step_%d.txt" % (s - 1))
        o1 = read_offsets(rd, "offsets_step_%d.txt" % s)
        if not o1 and s == nstep:
            o1 = read_offsets(rd, "offsets_end.txt")
        dur = (ev_end[s] - ev_start[s]) if (s in ev_start and s in ev_end) else None
        if o0 and o1 and dur and dur > 0:
            msgs = byts = 0.0
            for t in plan[s]:
                d = sum(o1.get(t, {}).get(p, 0) - o0.get(t, {}).get(p, 0) for p in o1.get(t, {}))
                msgs += d
                byts += d * size_of.get(t, 0) * 1024.0
            st["written"], st["dur"] = msgs, dur
            st["ach"], st["ach_mb"] = msgs / dur, byts / dur / 1048576.0
            st["ach_src"] = "written to Kafka (offsets) / step time"
        bk = steady(in_step(S_brk, s))
        st["b_in"] = avg(by_ts(bk, lambda rs: sum(fl(r["msg_in_s"]) or 0 for r in rs)).values()) if bk else None
        st["b_mbin"] = avg(by_ts(bk, lambda rs: sum(fl(r["mb_in_s"]) or 0 for r in rs)).values()) if bk else None
        st["b_mbout"] = avg(by_ts(bk, lambda rs: sum(fl(r["mb_out_s"]) or 0 for r in rs)).values()) if bk else None
        st["urp"] = peak(fl(r["urp"]) for r in bk)
        st["isr"] = peak(fl(r["isr_shrink_s"]) for r in bk)
        st["bp99"] = avg(by_ts(bk, lambda rs: peak(fl(r["produce_p99_ms"]) for r in rs)).values()) if bk else None
        st["heap"] = peak(fl(r["heap_used_mb"]) for r in bk)
        pk = steady(in_step(S_pods, s))
        kpods = [r for r in pk if r["role"] in ("broker", "controller")]
        cpu_ts = by_ts(kpods, lambda rs: sum(fl(r["cpu_m"]) or 0 for r in rs) / 1000.0)
        mem_ts = by_ts(kpods, lambda rs: sum(fl(r["mem_mi"]) or 0 for r in rs) / 1024.0)
        st["cpu_avg"], st["cpu_peak"] = avg(cpu_ts.values()), peak(cpu_ts.values())
        st["mem_avg"], st["mem_peak"] = avg(mem_ts.values()), peak(mem_ts.values())
        st["pods"] = {}
        for name in sorted(set(r["pod"] for r in pk)):
            rs = [r for r in pk if r["pod"] == name]
            st["pods"][name] = (rs[0]["role"], rs[0]["node"], avg(fl(r["cpu_m"]) for r in rs), peak(fl(r["cpu_m"]) for r in rs),
                                avg(fl(r["mem_mi"]) for r in rs), peak(fl(r["mem_mi"]) for r in rs))
        nd = steady(in_step(S_nodes, s))
        st["nodes"] = {}
        for name in sorted(set(r["node"] for r in nd)):
            rs = [r for r in nd if r["node"] == name]
            st["nodes"][name] = (avg(fl(r["cpu_m"]) for r in rs), peak(fl(r["cpu_m"]) for r in rs), avg(fl(r["cpu_pct"]) for r in rs),
                                 peak(fl(r["cpu_pct"]) for r in rs), avg(fl(r["kafka_cpu_m"]) for r in rs),
                                 avg(fl(r["mem_pct"]) for r in rs), avg(fl(r["kafka_mem_mi"]) for r in rs))
        # disk growth over the whole step window (first to last sample)
        dk = in_step(S_disk, s)
        st["disk"] = {}
        for b in sorted(set(r["broker"] for r in dk)):
            tot = by_ts([r for r in dk if r["broker"] == b], lambda rs: (sum(fl(r["used_kb"]) or 0 for r in rs), sum(fl(r["size_kb"]) or 0 for r in rs)))
            if len(tot) >= 2:
                t = list(tot.keys())
                u0, u1, sz = tot[t[0]][0], tot[t[-1]][0], tot[t[-1]][1]
                hrs = (t[-1] - t[0]) / 3600.0
                st["disk"][b] = ((u1 - u0) / 1048576.0, (u1 - u0) / 1048576.0 / hrs if hrs > 0 else None, u1 * 100.0 / sz if sz else None)
        grow = [v[1] for v in st["disk"].values() if v[1] is not None]
        st["gbh"] = avg(grow)
        gp = in_step(S_grp, s)
        st["lag_max"] = peak(by_ts(gp, lambda rs: sum(fl(r["lag"]) or 0 for r in rs)).values()) if gp else None
        pf = [r for r in PF if r["step"] == str(s)]
        sent = [(fl(r["sent"]) or 0, fl(r["avg_ms"])) for r in pf]
        tot_sent = sum(x[0] for x in sent)
        st["sent"] = tot_sent
        st["planned"] = sum(fl(r["planned_records"]) or 0 for r in pf)
        st["lat_avg"] = (sum(a * b for a, b in sent if b is not None) / tot_sent) if tot_sent else None
        st["lat_p99"] = peak(fl(r["p99_ms"]) for r in pf)
        st["lat_max"] = peak(fl(r["max_ms"]) for r in pf)
        st["errors"] = sum(int(fl(r["errors"]) or 0) for r in pf)
        st["unfinished"] = sum(1 for r in pf if r["finished"] != "yes")
        reasons = []
        if st["ach"] is None:
            reasons.append("no throughput samples")
        elif st["eff"] and st["ach"] < 0.95 * st["eff"]:
            reasons.append("achieved %.0f%% of target" % (st["ach"] * 100.0 / st["eff"]))
        if st["errors"]:
            reasons.append("%d producer error lines" % st["errors"])
        if st["urp"]:
            reasons.append("under-replicated partitions seen")
        if st["unfinished"]:
            reasons.append("%d producers did not finish" % st["unfinished"])
        st["verdict"] = "PASS" if not reasons else "CHECK"
        st["reasons"] = reasons
        steps.append(st)

    # ------------------------------------------------------------ produced vs consumed
    stopped_run = not done.startswith("complete")
    o_start = read_offsets(rd, "offsets_start.txt")
    o_end = read_offsets(rd, "offsets_end.txt") or read_offsets(rd, "offsets_final.txt")
    if not o_end:
        o_end = read_offsets(rd, "offsets_final.txt")
    com, grp_of = read_groups(rd, tag, sfx)
    trow = []
    tot = defaultdict(float)
    for t in sorted(cat_of, key=lambda x: (cats.index(cat_of[x]) if cat_of[x] in cats else 99, x)):
        planned = sum(float(plan[s][t]["records"]) for s in plan if t in plan[s])
        sent = sum(fl(r["sent"]) or 0 for r in PF if r["topic"] == t)
        produced = consumed = None
        if t in o_end and t in o_start:
            produced = sum(o_end[t].get(p, 0) - o_start[t].get(p, 0) for p in o_end[t])
        if t in com and t in o_start:
            consumed = sum((c - o_start[t].get(p, 0)) if c is not None else 0 for p, c in com[t].items())
        lat = [fl(r["p99_ms"]) for r in PF if r["topic"] == t]
        same = (produced is not None and consumed is not None and produced == consumed and produced >= sent)
        if same and sent >= planned:
            status = "OK"
        elif same and stopped_run:
            status = "OK-PARTIAL"
        else:
            status = "CHECK"
        npr = max([int(fl(r.get("producers")) or 1) for r in PF if r["topic"] == t] or [1])
        trow.append((cat_of[t], t, planned, sent, produced, consumed, peak(lat), grp_of.get(t, "-"), status, npr))
        tot["planned"] += planned
        tot["sent"] += sent
        tot["produced"] += produced or 0
        tot["consumed"] += consumed or 0
    n_ok = sum(1 for r in trow if r[8] in ("OK", "OK-PARTIAL"))

    # ------------------------------------------------------------ summary csv
    with open(os.path.join(rd, "summary_steps.csv"), "w", newline="") as fo:
        w = csv.writer(fo)
        w.writerow(["step", "target_msg_s", "achieved_msg_s", "achieved_mb_s", "kafka_cpu_avg_cores", "kafka_cpu_peak_cores",
                    "kafka_mem_avg_gib", "kafka_mem_peak_gib", "disk_gb_per_broker_per_hour", "produce_avg_ms", "produce_p99_max_ms",
                    "max_lag", "errors", "verdict"])
        n = lambda v, d: "" if v is None else ("%." + str(d) + "f") % v
        for st in steps:
            w.writerow([st["step"], st["eff"], n(st["ach"], 1), n(st["ach_mb"], 2), n(st["cpu_avg"], 2), n(st["cpu_peak"], 2),
                        n(st["mem_avg"], 2), n(st["mem_peak"], 2), n(st["gbh"], 2), n(st["lat_avg"], 1), n(st["lat_p99"], 1),
                        n(st["lag_max"], 0), st["errors"], st["verdict"]])

    # ------------------------------------------------------------ charts
    marks = []
    seen = set()
    for r in S_top:
        if r["phase"] == "RUNNING" and r["step"] not in seen:
            seen.add(r["step"])
            sidx = int(r["step"])
            marks.append((xm(r["ts"]), "step %s: %s msg/s" % (r["step"], eff[sidx - 1] if sidx - 1 < len(eff) else "?")))
    tgt_s = by_ts(S_top, lambda rs: sum(fl(r["target_msg_s"]) or 0 for r in rs))
    off_s = by_ts(S_top, lambda rs: sum(fl(r["offset_msg_s"]) or 0 for r in rs) if any(fl(r["offset_msg_s"]) is not None for r in rs) else None)
    con_s = by_ts(S_grp, lambda rs: sum(fl(r["consumed_s"]) or 0 for r in rs) if any(fl(r["consumed_s"]) is not None for r in rs) else None)
    lag_s = by_ts(S_grp, lambda rs: sum(fl(r["lag"]) or 0 for r in rs))
    charts = []
    charts.append(svg_chart("Throughput (msg/s): target vs produced vs consumed",
                            [("target", [(xm(t), v) for t, v in tgt_s.items()]), ("produced", [(xm(t), v) for t, v in off_s.items()]),
                             ("consumed", [(xm(t), v) for t, v in con_s.items()])], "msg/s", marks))
    kp = [r for r in S_pods if r["role"] in ("broker", "controller")]
    ser = []
    for name in sorted(set(r["pod"] for r in kp if r["role"] == "broker")):
        ser.append((name.replace(env["CLUSTER"] + "-", ""), [(xm(r["ts"]), (fl(r["cpu_m"]) or 0) / 1000.0 if fl(r["cpu_m"]) is not None else None) for r in kp if r["pod"] == name]))
    ctl = by_ts([r for r in kp if r["role"] == "controller"], lambda rs: sum(fl(r["cpu_m"]) or 0 for r in rs) / 1000.0)
    ser.append(("3 controllers", [(xm(t), v) for t, v in ctl.items()]))
    charts.append(svg_chart("Kafka pod CPU (cores)", ser, "cores", marks))
    ser = []
    for name in sorted(set(r["pod"] for r in kp if r["role"] == "broker")):
        ser.append((name.replace(env["CLUSTER"] + "-", ""), [(xm(r["ts"]), (fl(r["mem_mi"]) / 1024.0) if fl(r["mem_mi"]) is not None else None) for r in kp if r["pod"] == name]))
    charts.append(svg_chart("Broker pod memory (GiB) - mostly fixed 8g heap", ser, "GiB", marks))
    ser = []
    for name in sorted(set(r["node"] for r in S_nodes)):
        ser.append((name.split(".")[0] + " node", [(xm(r["ts"]), fl(r["cpu_pct"])) for r in S_nodes if r["node"] == name]))
    charts.append(svg_chart("Kafka node CPU % (whole node, includes app pods)", ser, "%", marks))
    ser = []
    for b in sorted(set(r["broker"] for r in S_disk)):
        dd = by_ts([r for r in S_disk if r["broker"] == b], lambda rs: sum(fl(r["used_kb"]) or 0 for r in rs) / 1048576.0)
        ser.append((b.replace(env["CLUSTER"] + "-", ""), [(xm(t), v) for t, v in dd.items()]))
    charts.append(svg_chart("Broker disk used (GB, data-0 + data-1)", ser, "GB", marks))
    ser = []
    for b in sorted(set(r["broker"] for r in S_brk)):
        ser.append((b.replace(env["CLUSTER"] + "-", ""), [(xm(r["ts"]), fl(r["produce_p99_ms"])) for r in S_brk
                                                         if r["broker"] == b and r["phase"] in ("RUNNING", "DRAIN", "DRAIN-STOP")]))
    charts.append(svg_chart("Broker Produce request time p99 (ms, broker side, load phase only)", ser, "ms", marks))
    charts.append(svg_chart("Consumer lag (messages, all kpt groups)", [("lag", [(xm(t), v) for t, v in lag_s.items()])], "messages", marks))

    # ------------------------------------------------------------ html
    H = []
    a = H.append
    a("<!DOCTYPE html><html><head><meta charset='utf-8'><title>Kafka PT %s</title><style>" % esc(env["RUN"]))
    a("body{font-family:Segoe UI,Arial,sans-serif;margin:24px;color:#111827;font-size:14px}h1{font-size:22px;margin:0}"
      "h2{font-size:17px;border-bottom:2px solid #e5e7eb;padding-bottom:4px;margin-top:28px}h4{margin:6px 0;font-size:13px}"
      "table{border-collapse:collapse;margin:8px 0;font-size:13px}th,td{border:1px solid #d1d5db;padding:4px 8px;text-align:right}"
      "th{background:#f3f4f6}td.l,th.l{text-align:left}.muted{color:#6b7280}.pass{color:#15803d;font-weight:600}"
      ".check{color:#b91c1c;font-weight:600}.box{background:#f9fafb;border:1px solid #e5e7eb;padding:10px 14px;margin:8px 0}"
      ".chart{margin:10px 0 18px 0;max-width:940px}.kpi{display:inline-block;margin:4px 18px 4px 0}.kpi b{font-size:18px}</style></head><body>")
    a("<h1>Kafka Performance Test - %s</h1>" % esc(env["RUN"]))
    a("<p style='margin:6px 0 2px 0'>Prepared by: <b>%s</b>, %s</p>" % (esc(author), esc(role)))
    a("<p class='muted'>Internal | perf-kafka / %s | generated %s | kpt-report %s | run end: %s</p>" % (
        esc(env["CLUSTER"]), time.strftime("%d-%b-%Y %H:%M"), VERSION, esc(done)))

    a("<h2>1. Test setup</h2><table>")
    rows = [("Mode", env["MODE"]), ("Steps", nstep), ("Minutes per step", mins),
            ("Requested msg/s", env["RATES"]), ("Effective msg/s (after per-topic rounding)", env["EFF_RATES"]),
            ("Base profile", "%s msg/s = 300 TPS (sheet)" % env["BASE"]), ("Topics", "%d (suffix %s)" % (len(cat_of), sfx)),
            ("Partitions / RF / min.insync", "%s / %s / %s" % (env["PARTS"], env["RF"], env["MINISR"])),
            ("Producer", "kafka-producer-perf-test, acks=all %s, text payload (notification/OTP topics: text + numbers)" % env.get("PRODUCER_PROPS", "")),
            ("Producer processes", "; ".join("%s: %s per topic" % (c, n) for c, n in prod_per_cat.items()) or "1 per topic"),
            ("Consumers", "%d groups (one per category), 3 consumers each, one per partition" % len(cats)),
            ("Kafka nodes allocatable", "%s cores, %s GiB" % (f(alloc_cpu, 1), f(alloc_mem, 1)))]
    for k, v in rows:
        a("<tr><th class='l'>%s</th><td class='l'>%s</td></tr>" % (esc(k), esc(v)))
    a("</table>")

    a("<h2>2. Result per step</h2>")
    for st in steps:
        cls = "pass" if st["verdict"] == "PASS" else "check"
        pct = (st["cpu_avg"] * 100.0 / alloc_cpu) if (st["cpu_avg"] is not None and alloc_cpu) else None
        a("<div class='box'><b>Step %d - target %s msg/s (%s MB/s)</b> &nbsp; <span class='%s'>%s</span> %s<br>" % (
            st["step"], f(st["eff"], 0), f(st["eff_mb"], 2), cls, st["verdict"],
            ("<span class='muted'>(" + esc("; ".join(st["reasons"])) + ")</span>") if st["reasons"] else ""))
        if st.get("written") is not None:
            a("Messages written to Kafka in this step: <b>%s</b> in %s s.<br>" % (f(st["written"], 0), f(st["dur"], 0)))
        a("At <b>%s msg/s</b> (%s MB/s) received on Kafka, the 3 brokers + 3 controllers used <b>%s cores</b> on average (peak %s) = %s of %s allocatable cores, "
          "<b>%s GiB</b> memory (peak %s), and storage grew <b>%s GB per broker per hour</b> (every broker holds one full copy, RF=3)." % (
              f(st["ach"], 0), f(st["ach_mb"], 2), f(st["cpu_avg"], 2), f(st["cpu_peak"], 2), f(pct, 1, "%"), f(alloc_cpu, 1),
              f(st["mem_avg"], 1), f(st["mem_peak"], 1), f(st["gbh"], 2)))
        a("<br><span class='kpi'>produce latency avg <b>%s ms</b></span><span class='kpi'>worst topic p99 <b>%s ms</b></span>"
          "<span class='kpi'>max consumer lag <b>%s</b></span><span class='kpi'>URP max <b>%s</b></span><span class='kpi'>errors <b>%d</b></span>"
          "<span class='kpi muted'>samples %d</span></div>" % (
              f(st["lat_avg"], 1), f(st["lat_p99"], 0), f(st["lag_max"], 0), f(st["urp"], 0), st["errors"], st["samples"]))
    a("<table><tr><th>Step</th><th>Target msg/s</th><th>Achieved msg/s</th><th>MB/s in</th><th>Broker MB/s out</th>"
      "<th>Kafka CPU avg</th><th>Kafka CPU peak</th><th>Kafka mem avg GiB</th><th>Disk GB/h per broker</th>"
      "<th>Prod avg ms</th><th>Prod p99 ms</th><th>Broker p99 ms</th><th>Max lag</th><th>Verdict</th></tr>")
    for st in steps:
        a("<tr><td>%d</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td class='%s'>%s</td></tr>" % (
            st["step"], f(st["eff"], 0), f(st["ach"], 0), f(st["ach_mb"], 2), f(st["b_mbout"], 2), f(st["cpu_avg"], 2), f(st["cpu_peak"], 2),
            f(st["mem_avg"], 1), f(st["gbh"], 2), f(st["lat_avg"], 1), f(st["lat_p99"], 0), f(st["bp99"], 1), f(st["lag_max"], 0),
            "pass" if st["verdict"] == "PASS" else "check", st["verdict"]))
    a("</table>")

    a("<h2>3. Kafka pods per step (CPU cores, memory GiB)</h2>")
    for st in steps:
        a("<h4>Step %d - %s msg/s</h4><table><tr><th class='l'>Pod</th><th class='l'>Role</th><th class='l'>Node</th>"
          "<th>CPU avg</th><th>CPU peak</th><th>Mem avg</th><th>Mem peak</th></tr>" % (st["step"], f(st["eff"], 0)))
        for name, v in st["pods"].items():
            a("<tr><td class='l'>%s</td><td class='l'>%s</td><td class='l'>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (
                esc(name), esc(v[0]), esc(v[1].split(".")[0]), f(None if v[2] is None else v[2] / 1000.0, 2), f(None if v[3] is None else v[3] / 1000.0, 2),
                f(None if v[4] is None else v[4] / 1024.0, 2), f(None if v[5] is None else v[5] / 1024.0, 2)))
        a("</table>")

    a("<h2>4. Kafka nodes per step</h2><p class='muted'>Node figures include app pods running on kafbroker nodes; the Kafka columns are broker + controller pods only.</p>")
    a("<table><tr><th>Step</th><th class='l'>Node</th><th>Node CPU avg cores</th><th>Node CPU peak</th><th>Node CPU avg %</th><th>Node CPU peak %</th>"
      "<th>Kafka CPU avg cores</th><th>Node mem avg %</th><th>Kafka mem avg GiB</th></tr>")
    for st in steps:
        for name, v in st["nodes"].items():
            a("<tr><td>%d</td><td class='l'>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (
                st["step"], esc(name.split(".")[0]), f(None if v[0] is None else v[0] / 1000.0, 2), f(None if v[1] is None else v[1] / 1000.0, 2),
                f(v[2], 0), f(v[3], 0), f(None if v[4] is None else v[4] / 1000.0, 2), f(v[5], 0), f(None if v[6] is None else v[6] / 1024.0, 1)))
    a("</table>")

    a("<h2>5. Storage per step</h2><table><tr><th>Step</th><th class='l'>Broker</th><th>Growth GB</th><th>GB per hour</th><th>Used % at step end</th></tr>")
    for st in steps:
        for b, v in st["disk"].items():
            a("<tr><td>%d</td><td class='l'>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (st["step"], esc(b), f(v[0], 2), f(v[1], 2), f(v[2], 2)))
    a("</table><p class='muted'>Retention is 7 days; delete the %s topics after the test (./kpt-setup.sh cleanup) to free this space.</p>" % esc(sfx))

    a("<h2>6. Produced vs consumed per topic (whole run)</h2>")
    if stopped_run:
        a("<p class='check'>Run was stopped before the plan finished (%s). OK-PARTIAL = everything written was consumed, but fewer than planned were sent.</p>" % esc(done))
    a("<p>%d of %d topics OK. Planned %s, producer sent %s, written to Kafka (offsets) %s, consumed %s.</p>" % (
        n_ok, len(trow), f(tot["planned"], 0), f(tot["sent"], 0), f(tot["produced"], 0), f(tot["consumed"], 0)))
    a("<table><tr><th class='l'>Category</th><th class='l'>Topic</th><th>Producers</th><th>Planned</th><th>Sent (producer)</th><th>Written (offsets)</th>"
      "<th>Consumed (group)</th><th>Worst p99 ms</th><th class='l'>Group</th><th>Status</th></tr>")
    for r in trow:
        a("<tr><td class='l'>%s</td><td class='l'>%s</td><td>%d</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td class='l'>%s</td><td class='%s'>%s</td></tr>" % (
            esc(r[0]), esc(r[1]), r[9], f(r[2], 0), f(r[3], 0), f(r[4], 0), f(r[5], 0), f(r[6], 0), esc(r[7]), "pass" if r[8].startswith("OK") else "check", r[8]))
    a("</table>")

    a("<h2>7. Charts</h2>")
    for c in charts:
        a(c)

    a("<h2>8. Producer latency per category and step</h2><p class='muted'>Topics with several producers: avg is weighted by messages sent; p99 and max are the worst single producer.</p>"
      "<table><tr><th>Step</th><th class='l'>Category</th><th>Topics</th><th>Sent</th>"
      "<th>Avg ms</th><th>p99 ms (worst topic)</th><th>Max ms</th><th>Errors</th></tr>")
    for s in range(1, nstep + 1):
        for c in cats:
            pf = [r for r in PF if r["step"] == str(s) and r["category"] == c]
            sent = sum(fl(r["sent"]) or 0 for r in pf)
            la = (sum((fl(r["sent"]) or 0) * (fl(r["avg_ms"]) or 0) for r in pf) / sent) if sent else None
            a("<tr><td>%d</td><td class='l'>%s</td><td>%d</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%d</td></tr>" % (
                s, esc(c), len(pf), f(sent, 0), f(la, 1), f(peak(fl(r["p99_ms"]) for r in pf), 0), f(peak(fl(r["max_ms"]) for r in pf), 0),
                sum(int(fl(r["errors"]) or 0) for r in pf)))
    a("</table>")

    a("<h2>9. How to read this</h2><ul>")
    a("<li>Achieved msg/s = messages written to Kafka in the step (topic end offsets, what the brokers really stored) / step time. The 15 s live samples are only used for charts and CPU/memory averages.</li>")
    a("<li>Averages skip the first sample of each step (ramp-up). Disk growth uses the full step window.</li>")
    a("<li>Broker memory stays close to the fixed 8g heap; CPU, disk growth and latency are the load signals.</li>")
    a("<li>Kafka disks are NFS (Trident ONTAP-NAS); a rise in produce latency with flat CPU points at storage.</li>")
    a("<li>Node CPU includes app pods on the kafbroker nodes; use the Kafka columns for Kafka's own share.</li>")
    a("<li>Broker request-time percentiles are JMX histograms (recent-weighted), shown as a trend, not exact per-request values.</li>")
    a("<li>Producer latency = time from send to broker ack with acks=all (includes replication to 2 followers). Producer settings and the number of producers per tx topic match epay_transaction_service (linger.ms=5, batch.size=16384, retries=3, 12 pods = HPA min).</li>")
    a("</ul><p>Prepared by: <b>%s</b>, %s</p>" % (esc(author), esc(role)))
    a("<p class='muted'>Raw data: samples_*.csv, producers_final.csv, events.log, offsets_*.txt, groups_final.txt in %s</p>" % esc(rd))
    a("</body></html>")

    out = os.path.join(rd, "report.html")
    with open(out, "w") as fo:
        fo.write("\n".join(H))
    print("report: %s" % out)
    for st in steps:
        print("  step %d: target %s msg/s, achieved %s msg/s, Kafka CPU avg %s cores, mem %s GiB, disk %s GB/h/broker, p99 %s ms -> %s" % (
            st["step"], f(st["eff"], 0), f(st["ach"], 0), f(st["cpu_avg"], 2), f(st["mem_avg"], 1), f(st["gbh"], 2), f(st["lat_p99"], 0), st["verdict"]))
    print("  topics produced = consumed: %d of %d" % (n_ok, len(trow)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
