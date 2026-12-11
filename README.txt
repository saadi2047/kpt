KAFKA PT KIT - perf-kafka (SBI ePay 2.0)                         version 2026-12-11.1
==================================================================================
Put all files in ONE directory on the bastion, e.g. kafka-pt/
  kpt.conf        settings (namespace, cluster, suffix -pt, disk limit 70%, refresh 15s)
  topics.csv      42 topics: category, topic, msg/s at 300 TPS, size KB, [producers]  (edit only this for new topics)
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
  Enter = default at every question: single, 1340 msg/s (300 TPS), 60 min | step mode: 1x-4x of 300 TPS, 10 min per step

During the run
  Ctrl+C  ->  [s] stop test + report   [d] detach (test keeps running in pod)   [c] continue
  ./kpt-run.sh --attach      re-open the live screen (after detach or SSH drop)
  ./kpt-run.sh --stop        stop producers, let consumers drain 30s, stop consumers
  ./kpt-run.sh --report      rebuild HTML report
  ./kpt-run.sh --list        list runs
  Auto-stop if a broker disk passes 80%.

Output: runs/kpt_<date_time>/report.html  (+ summary_steps.csv and raw samples_*.csv)

Consumers: one group per category (9 groups), 3 consumers each = one per partition.
Producers: kafka-producer-perf-test, acks=all + PRODUCER_PROPS from kpt.conf (linger.ms=5 retries=3 batch.size=16384,
  same as epay_transaction_service). tx topics use 12 producers each (transaction-service HPA min); the topic's
  rate is split across them, total unchanged. Other topics: 1 producer. ~75 producers + 27 consumers in kpt-client.

Report author is set in kpt.conf (REPORT_AUTHOR / REPORT_ROLE).
Rebuild an old run's report with the new layout: ./kpt-run.sh --report kpt_20261210_192202

Live screen colours: STARTING (yellow), LOAD RUNNING (green), DRAINING (cyan), STOPPED (red); values green/yellow/red.
  Turn off with COLOR="0" in kpt.conf or NO_COLOR=1 ./kpt-run.sh
Report sections: 1 setup | 2 result per step | 3 first minute of load | 4 pods | 5 nodes | 6 storage (allocated/used/available)
  | 7 produced vs consumed per topic | 8 latency (whole-run + steady after 2 min) | 9 charts | 10 overall summary | 11 how to read
  Every table has a TOTAL row.


BACKGROUND MODE (2026-12-11) - network/SSH drops do not affect the test
  BG_MONITOR="1" in kpt.conf (default). ./kpt-run.sh starts the load in the pod, then starts the
  monitor + report builder with nohup/setsid on the bastion, then shows the live screen (viewer).
  ./kpt-run.sh --watch [RUN]   open the live screen again (Ctrl+C closes only the viewer)
  ./kpt-run.sh --attach [RUN]  after a disconnect: restarts the monitor if it died, then the live screen
  ./kpt-run.sh --stop [RUN]    stop the test (monitor then drains, saves data, builds the report)
  ./kpt-run.sh --list          shows finished / running runs
  monitor log: runs/<RUN>/monitor.log   latest screen: runs/<RUN>/screen.txt
CLIENT POD
  CLIENT_NODE / CLIENT_CPU_* / CLIENT_MEM_* in kpt.conf. ./kpt-setup.sh pod re-creates a running pod
  if its node or limits differ (asks first; run ./kpt-setup.sh payload afterwards).
