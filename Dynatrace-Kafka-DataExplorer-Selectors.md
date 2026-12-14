# Dynatrace Data Explorer: Kafka CPU and memory tables (cores and GiB)

Environment: preprod, namespace `perf-kafka`, nodes `kafbroker1/2/3`
Tool: classic Data Explorer -> Advanced mode -> visualization **Table**
Audience: internal team

Units:
- CPU metrics are in millicores. The selectors divide by 1000, so the table shows cores.
- Memory metrics are in bytes. Data Explorer shows them as GiB by itself.

---

## How to build each table

1. Open Data Explorer and switch to **Advanced mode**.
2. Add one query (A, B, C...) per line below. Copy each selector exactly.
3. Set visualization to **Table**.
4. Set the timeframe to the load run window (example: 11 Dec 17:25 to 18:27 for the 2500 msg/s run).
5. Click **Pin to dashboard**. Make one tile for nodes and one tile for pods.

If the columns do not join into one row per node in your version, make one Table tile per query.

---

## Table 1: Kafka nodes

A. CPU used avg (cores)
```
builtin:kubernetes.node.cpu_usage:filter(prefix("k8s.node.name","kafbroker")):splitBy("k8s.node.name"):sum:fold(avg)/1000
```

B. CPU used peak (cores)
```
builtin:kubernetes.node.cpu_usage:filter(prefix("k8s.node.name","kafbroker")):splitBy("k8s.node.name"):sum:fold(max)/1000
```

C. CPU allocatable (cores)
```
builtin:kubernetes.node.cpu_allocatable:filter(prefix("k8s.node.name","kafbroker")):splitBy("k8s.node.name"):sum:fold(avg)/1000
```

D. Memory used avg
```
builtin:kubernetes.node.memory_working_set:filter(prefix("k8s.node.name","kafbroker")):splitBy("k8s.node.name"):sum:fold(avg)
```

E. Memory used peak
```
builtin:kubernetes.node.memory_working_set:filter(prefix("k8s.node.name","kafbroker")):splitBy("k8s.node.name"):sum:fold(max)
```

F. Memory allocatable
```
builtin:kubernetes.node.memory_allocatable:filter(prefix("k8s.node.name","kafbroker")):splitBy("k8s.node.name"):sum:fold(avg)
```

Expected allocatable per node: about 15.5 cores and 93.2 GiB.

---

## Table 2: Kafka pods by workload (namespace perf-kafka)

A. CPU used avg (cores)
```
builtin:kubernetes.workload.cpu_usage:filter(eq("k8s.namespace.name","perf-kafka")):splitBy("k8s.workload.name"):sum:fold(avg)/1000
```

B. CPU used peak (cores)
```
builtin:kubernetes.workload.cpu_usage:filter(eq("k8s.namespace.name","perf-kafka")):splitBy("k8s.workload.name"):sum:fold(max)/1000
```

C. Memory used avg
```
builtin:kubernetes.workload.memory_working_set:filter(eq("k8s.namespace.name","perf-kafka")):splitBy("k8s.workload.name"):sum:fold(avg)
```

D. Memory used peak
```
builtin:kubernetes.workload.memory_working_set:filter(eq("k8s.namespace.name","perf-kafka")):splitBy("k8s.workload.name"):sum:fold(max)
```

The Kafka pods have no requests or limits. Compare their usage with the node allocatable in Table 1.

---

## Notes (not confirmed on our tenant yet)

- **Table 2 is one row per workload, not per pod.** `perf-kafka-cluster-broker` = total of 3 brokers (divide by 3 for one broker). `perf-kafka-cluster-controller` = total of 3 controllers.
- **Node CPU** = sum of all pods on the node (Kafka + app pods). It does not include OS overhead, so it can be slightly lower than `oc adm top node`.
- **Memory** = working set. It includes active Linux file cache, same as `oc adm top`. Real Kafka memory (`anon`) is lower: about 6 to 9 GiB per broker. Check it with step 10 of KPT-Runbook.md.
- **Cross-check** one run against the kpt report (sections 4, 5 and 10). Values should be close. If CPU looks 1000x off, remove the `/1000`.
- **Access:** if we cannot pin to a shared dashboard, send this file to the Dynatrace admin team.
