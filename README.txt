KAFKA PT KIT - perf-kafka (SBI ePay 2.0)                         version 2026-12-10.2
==================================================================================
Put all files in ONE directory on the bastion, e.g. kafka-pt/
  kpt.conf        settings (namespace, cluster, suffix -pt, disk limit 70%, refresh 15s)
  topics.csv      42 topics: category, topic, msg/s at 300 TPS, size KB  (edit only this for new topics)
  kpt-setup.sh    check / pod / topics / payload / status / cleanup
  kpt-run.sh      run the test (asks mode, msg/sec, duration, confirm)
  kpt-monitor.py  live screen + CSV data (started by kpt-run.sh)
  kpt-report.py   HTML report (started by kpt-run.sh)

Make executable once:   chmod +x kpt-setup.sh kpt-run.sh kpt-monitor.py kpt-report.py
Needs on bastion: oc (logged in), bash, python3 (3.6+). Terminal at least 120 columns wide.

ORDER
 1. ./kpt-setup.sh check      read-only  brokers, disks, Kafka nodes
 2. ./kpt-setup.sh pod        MUTATING   test pod kpt-client (live oc apply, not GitLab), asks y/N
 3. ./kpt-setup.sh topics     MUTATING   42 topics <name>-pt, 3 partitions, RF 3, minISR 2, asks y/N
 4. ./kpt-setup.sh payload               builds 1/5/10 KB text messages, copies into pod
 5. ./kpt-run.sh                         the test (see below)
 6. ./kpt-setup.sh cleanup    MUTATING   deletes only *-pt topics + kpt-* groups, then asks about the pod

kpt-run.sh asks:
  mode      1) single rate   2) step mode (ramp up in one run)
  msg/sec   presets or Manual (any number). Every topic is scaled from topics.csv, same mix.
  duration  minutes (single) or minutes per step (step mode). Presets or Manual.
  then shows the plan + DISK CHECK (blocks the run if any broker would pass 70%) -> y/N

During the run
  Ctrl+C  ->  [s] stop test + report   [d] detach (test keeps running in pod)   [c] continue
  ./kpt-run.sh --attach      re-open the live screen (after detach or SSH drop)
  ./kpt-run.sh --stop        stop producers, let consumers drain 30s, stop consumers
  ./kpt-run.sh --report      rebuild HTML report
  ./kpt-run.sh --list        list runs
  Auto-stop if a broker disk passes 80%.

Output: runs/kpt_<date_time>/report.html  (+ summary_steps.csv and raw samples_*.csv)

Consumers: one group per category (9 groups), 3 consumers each = one per partition.
Producers: one kafka-producer-perf-test per topic, acks=all.
