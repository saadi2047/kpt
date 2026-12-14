# Kafka PT Runbook: cleanup, re-setup and start a new load

Cluster: `perf-kafka-cluster` in namespace `perf-kafka` (preprod)
Kit folder: `/home/osuser/saadi/M/Muzzammil/All/kafka-pt/kafa-pt-v2`
Client pod: `kpt-client` on `zookeeper3.preprod.epay.sbi` (limit 24 cpu / 32Gi)
Prepared by: Saadi M Muzzammil, Sr. Kafka Administrator. Audience: internal team.

> ⚠️ = MUTATING command. These change only the temporary test objects (the `-pt` topics, the `kpt-*` consumer groups and the `kpt-client` pod). They are live test actions, not GitLab-managed changes.
> Everything else is read-only.

---

## 1. Go to the kit folder and check the cluster

```
cd /home/osuser/saadi/M/Muzzammil/All/kafka-pt/kafa-pt-v2
./kpt-setup.sh check
./kpt-run.sh --list
```

Check:
- 3 brokers Running
- no run shows `running/unknown` in `--list`. If one does, stop it first: `./kpt-run.sh --stop <RUN>`
- no other load test is running on the kafbroker nodes or on zookeeper3 (ask the app team)

---

## 2. Decide if a cleanup is needed

Check broker disk usage (read-only):

```
for p in $(oc get pod -n perf-kafka -l strimzi.io/cluster=perf-kafka-cluster,strimzi.io/broker-role=true -o name); do echo $p; oc exec -n perf-kafka $p -c kafka -- df -h /var/lib/kafka/data-0 /var/lib/kafka/data-1 | tail -2; done
```

Each broker has 2 x 100 GB disks (200 GB per broker).

Disk growth per 61-minute run (per broker):

| Rate (msg/s) | GB per broker added |
|---|---|
| 1340 | about 22 |
| 1750 | about 29 |
| 2160 | about 36 |
| 2500 | about 42 |

Rule: if used + the run's GB is more than about 120 GB per broker (60%), clean up first (step 3).
If not, skip to step 7.

Notes:
- Storage growth in the report is end minus start, so it is exact without a cleanup.
- A cleanup does **not** reset memory. For real Kafka memory use step 10 (memory.stat `anon`).

---

## 3. ⚠️ Cleanup (test topics and groups only)

```
./kpt-setup.sh cleanup
```

Answers:
- delete `-pt` topics and `kpt-*` groups: **y**
- also delete client pod `kpt-client`: **n**
- also delete pull secret `kpt-jfrog-pull`: **n** (only say y after the last test)

---

## 4. Wait until disk space is back

Run the disk command from step 2 every minute until each disk shows only a few GB used (about 1 to 2%).
This normally takes 1 to 3 minutes.

---

## 5. ⚠️ Client pod (only if needed)

Check the pod:

```
oc get pod kpt-client -n perf-kafka -o wide
```

- Running on `zookeeper3.preprod.epay.sbi`: nothing to do, go to step 6.
- Missing, not Running, or on another node:

```
./kpt-setup.sh pod
oc get pod kpt-client -n perf-kafka -o wide
```

Answer **y** to recreate and **y** to create. After a new pod, step 6 must also run `payload`.

---

## 6. ⚠️ Create topics and payload files

```
./kpt-setup.sh topics
./kpt-setup.sh payload
./kpt-setup.sh status
```

Expected:
- topics: `created/present: 42   failed: 0`
- status: `-pt topics: 42`, `kpt groups: none`, 4 payload files in `/tmp/kpt`

`payload` is needed only after a new client pod, but running it again is safe.

---

## 7. Start the load

```
./kpt-run.sh
```

Menu answers:

| Question | Type |
|---|---|
| Run mode | `1` (Single rate) |
| Messages per second | `1` = 1340, `2` = 2500, or `5` then your value (for example `1750`, `2160`) |
| Duration | `3` = 60 min, or `5` then `61` |

Check the plan screen before typing `y`:
- EFF msg/s and MB/s are as expected (2500 -> 2503 msg/s, 11.74 MB/s; 1750 -> 1750 msg/s, 8.22 MB/s)
- DISK CHECK shows `ok` for all 3 brokers

Type `y`. The load starts in the client pod and the monitor starts in the background.
The live screen opens by itself.

---

## 8. During the run

| Need | Command |
|---|---|
| Close the live screen (test keeps running) | `Ctrl+C` |
| Open the live screen again | `./kpt-run.sh --watch` |
| After a network drop, if `--watch` says the monitor is not running | `./kpt-run.sh --attach` |
| Stop the test early (report still gets built) | `./kpt-run.sh --stop` |
| List runs | `./kpt-run.sh --list` |

Check at 4 to 5 minutes:
- CLIENT POD below about 20 cores (limit 24)
- PROD-LOG/s close to TARGET/s
- lag steady, not growing
- URP 0, ERR 0, all groups show MEMBERS 3

After a network drop: log in again, `cd` to the kit folder, run `./kpt-run.sh --watch`.

---

## 9. After the run

The report is built automatically:

```
./kpt-run.sh --list
```

The run shows `finished, report`. Report file:
`/home/osuser/saadi/M/Muzzammil/All/kafka-pt/kafa-pt-v2/runs/<RUN>/report.html`

Rebuild a report if needed:

```
./kpt-run.sh --report <RUN>
```

---

## 10. Real Kafka memory (read-only, run near the end of each load)

Pod and node memory include Linux file cache, which grows on its own. Kafka's real memory is `anon`.

```
for p in $(oc get pod -n perf-kafka -l strimzi.io/cluster=perf-kafka-cluster,strimzi.io/broker-role=true -o name); do echo $p; oc exec -n perf-kafka $p -c kafka -- grep -E '^(anon|active_file|file) ' /sys/fs/cgroup/memory.stat; done
```

- `anon`: real Kafka memory (bytes). Divide by 1073741824 for GiB. Seen so far: about 6 to 9 GiB per broker.
- `active_file`: cache that is counted in pod memory.
- `file`: total cache, freed by the OS when needed.

---

## 11. Latency spike check (read-only, after the run)

```
cd /home/osuser/saadi/M/Muzzammil/All/kafka-pt/kafa-pt-v2/runs/<RUN>
awk -F, 'NR>1 && $12>5000 {print $1, $2, $6, $11, $12}' samples_topics.csv | head -20
awk -F, 'NR>1 && $5=="kpt-client" && $8>18000 {print $1, $2, $8}' samples_pods.csv | head -20
```

- First list: times when producers saw max latency above 5 s (time, seconds into run, topic, avg ms, max ms).
- Second list: times when the client pod used more than 18 cores.
- If the times match, the spike came from the test client, not Kafka.

---

## 12. ⚠️ Final cleanup (after the last test only)

```
cd /home/osuser/saadi/M/Muzzammil/All/kafka-pt/kafa-pt-v2
./kpt-setup.sh cleanup
```

Answer **y** to all three: topics and groups, client pod, pull secret.
The pull secret holds a personal JFrog login, so delete it after testing.
