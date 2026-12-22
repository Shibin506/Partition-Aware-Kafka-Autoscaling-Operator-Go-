# Partition-aware Kafka autoscaling operator

A Kubernetes operator, written in Go with Kubebuilder, that scales Kafka consumer Deployments (or StatefulSets) on consumer-group lag. It:

- sizes the group for **the incoming rate plus draining the backlog within a target number of seconds**, not for a lag count;
- **caps replicas at the topic's partition count**, since a consumer past that sits idle;
- **picks only replica counts that change the busiest consumer's load**. With 12 partitions, 5 consumers still leave some consumer with 3 partitions, exactly like 4, so 5 is never chosen;
- **learns each pod's real throughput** from what the consumers achieve while they are behind;
- holds scale-downs for a **stabilization window**, so a short dip between or inside bursts does not remove pods the burst still needs.

I built it because KEDA's Kafka scaler flapped during short bursts. A lag *threshold* sees nothing until the lag exists. It scales after the backlog has built up, then gives the pods back between bursts. Every change of the group's membership also pauses consumption for a rebalance.

What `kubectl get cas` shows (illustrative values):

```
NAME             TARGET           PARTITIONS   CURRENT   DESIRED   LAG     LAG-S
orders-workers   orders-workers   12           4         6         31840   2.1
```

## How it decides

Each poll (default 5 s) reads the log-end and committed offsets of every partition with franz-go's admin client. Two readings give the produce rate and the consume rate. Then, in [`internal/scaler`](internal/scaler/scaler.go) (a pure function with no Kafka, Kubernetes or clock):

```
need      = produceRate + lag / targetLagSeconds          # msg/s the group must sustain
capacity  = n consumers on P partitions at c msg/s each
          = c * P / ceil(P / n)                           # the busiest consumer limits everyone
replicas  = smallest n with capacity(n) * targetUtilization >= need
          clamped to [minReplicas, min(maxReplicas, P)]
```

- **c (messages/s per pod)** comes from the spec if you know it. Otherwise it is learned: while the group is behind and every pod is ready, `consumeRate / effective consumers` measures c. The estimate rises quickly and falls slowly, because rebalance pauses only ever make it look lower. While the group keeps up, `produceRate / effective consumers` is a lower bound and is used until the first measurement. Before either exists, it falls back to the classic one-pod-per-`lagPerReplica` rule.
- **Scale-up** happens at once by default (`scaleUpCooldown: 0s`), because lag grows faster than pods start.
- **Scale-down** goes only to the highest recommendation within `scaleDownStabilization` (120 s), optionally limited to `maxScaleDownStep` pods at a time.
- `targetUtilizationPercent` (70) leaves headroom for rebalance pauses and noise.

The learned rate, the recommendation history and the last offset sample live in the resource's status, so a restarted operator carries on where it stopped.

## Results

### Simulator (deterministic, runs in `go test`)

[`internal/sim`](internal/sim/sim.go) replays a traffic trace one simulated second at a time:

- 12 partitions, 5,000 msg/s per pod;
- 5 s pod start-up;
- a 2 s consumption pause on every group membership change.

It compares this operator with a model of KEDA's Kafka scaler driving the HPA (lag threshold 5,000, 15 s sync, 10% tolerance, the HPA's scale-up rate limits, scale-down stabilization) and with a fixed 12 pods. `go run ./cmd/simulate` prints the following ([full output](docs/simulation.txt)).

The scenario is a two-hour daily curve (2K → 20K → 2K msg/s) with 10–45 s bursts to 50K msg/s every 4–8 minutes:

| policy | avg pods | vs fixed 12 | max lag | p99 lag | seconds over 5 s | scale events | flaps* |
|---|---:|---:|---:|---:|---:|---:|---:|
| fixed 12 pods | 12.00 | – | 1 s | 0 s | 0 | 0 | 0 |
| KEDA, default 300 s window | 9.50 | −21% | 36 s | 30 s | 813 | 66 | 13 |
| KEDA, 30 s window | 5.82 | −51% | 36 s | 32 s | 2,767 | 272 | 148 |
| **this operator** | **7.66** | **−36%** | **9 s** | **5 s** | **61** | 44 | **4** |

\* a flap is a reversal of scaling direction within 60 s of the previous change.

![simulator chart](docs/simulation.svg)

`TestDiurnalComparison` checks these relationships on five seeds, so a change that breaks them fails CI. Two limits of these numbers:

- When bursts come every 1.5–3 minutes (`-scenario bursty`), there is no quiet time to give back. The operator then stays at 12 pods, the same as fixed, while KEDA saves 8–36% but runs up to 35 s behind.
- The operator's worst case is set by physics. While new pods start (5 s here) and the group rebalances, nobody can consume faster. Lag stays under 5 s for 99% of the time, not always.

### On a cluster (kind + Strimzi + KEDA + k6)

[`bench/`](bench/) runs the same comparison for real. It uses:

- a kind cluster with Strimzi 0.47 running single-node Kafka 4.0 (KRaft) and a 12-partition topic per run;
- a [demo consumer](cmd/demo-consumer/main.go) limited to 5,000 msg/s per pod;
- KEDA 2.17 with its Kafka scaler, and this operator.

The [k6 profile](bench/k6/traffic.js) (xk6-kafka) squeezes a daily curve into 20 minutes, with bursts to 50K msg/s. It runs against each policy in turn.

The [recorder](cmd/bench-recorder/main.go) samples lag, rates and replicas every second. It computes lag in seconds as the age of the oldest unconsumed message, from each partition's log-end-offset history, so it reads no messages. [`bench-report`](cmd/bench-report/main.go) turns the CSVs into a table. The [Benchmark workflow](.github/workflows/bench.yml) does all of this on a GitHub runner and attaches the CSVs and a chart.

#### Results so far (CI, 4-vCPU GitHub runner, 20 min of load per policy)

Two runs so far; neither measures what the operator can do yet, for the reasons below.

| run | policy | messages | peak msg/s | avg pods | max lag | p99 lag | s over 5 s | scale events | flaps |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | this operator | 19.07M | 51,828 | 8.94 | 32.5 s | 29.5 s | 261 | 16 | 3 |
| 1 | KEDA, defaults | 19.07M | 50,962 | 10.20 | 31.5 s | 27.5 s | 256 | 3 | 0 |
| 1 | KEDA, 30 s window | 19.07M | 50,391 | 5.26 | 37.5 s | 36.5 s | 408 | 38 | 23 |
| [2](docs/bench/run-2/) | this operator | 19.07M | 50,940 | 11.49 | 30.5 s | 28.5 s | 251 | 4 | 0 |
| [2](docs/bench/run-2/) | KEDA, defaults | 19.07M | 50,325 | 10.10 | 32.5 s | 27.5 s | 273 | 4 | 0 |
| [2](docs/bench/run-2/) | KEDA, 30 s window | 19.07M | 51,103 | 5.33 | 46.5 s | 43.5 s | 441 | 38 | 23 |

The fixed-12 baseline is missing from both runs.

What these runs show:

- **50K msg/s is reached.** k6 drives 50–52K msg/s at peak and 19M messages per run.
- **The cluster was short of CPU, and that explains most of the lag.**
  - The k6 pod reserved a whole CPU. On the one 4-vCPU node, next to Kafka and 12 workers, that left no room. In run 2, only 10 of the operator's 12 workers were ever ready; the other 2 stayed Pending. KEDA's 30 s run also never had more than 10 ready.
  - With the fixed 12 workers already running, the k6 pod could not be scheduled at all, which is why the baseline is missing.
  - The 10 ready workers peaked at ~43K msg/s. Every 50K burst therefore built ~30 s of lag, whatever the policy.
- **The not-ready pods also exposed a bug in the operator.**
  - The operator only learned a consumer's capacity while every replica was ready. Its only estimate was 436 msg/s, taken while the first consumer was still starting; the configured capacity is 5,000.
  - With that estimate, 2K msg/s already looked like more than 12 pods' worth. So in run 2 the operator went to the 12-pod cap at the start and stayed there (11.49 avg pods, no flaps, no savings).
  - In run 1 it averaged 8.94 pods but changed direction 3 times.
- **Fixed since run 2:**
  - k6 now reserves 250m of CPU. It has no limit, so it can still use as much as it needs.
  - `bench/run.sh` fails within 2 minutes if k6 can't be scheduled, and prints what is allocated on the node.
  - If replicas are still not ready 60 s after the last scale, the operator now learns from the ready ones ([`learn`](internal/scaler/scaler.go), tested in `TestLearnsRate`).
- **Not claimed yet:** lag under 5 s, no flapping, and fewer pods than fixed on a cluster. The next run's results will go in [docs/bench](docs/bench/), whatever they show.

## Using it

```yaml
apiVersion: autoscaling.shibin.dev/v1alpha1
kind: ConsumerAutoscaler
metadata:
  name: orders-workers
spec:
  scaleTargetRef: {kind: Deployment, name: orders-workers}
  kafka:
    bootstrapServers: ["my-cluster-kafka-bootstrap.kafka:9092"]
    topic: orders
    consumerGroup: orders-workers
  minReplicas: 1
  maxReplicas: 50           # the partition count caps this anyway
  policy:
    targetLagSeconds: 5
    targetUtilizationPercent: 70
    scaleDownStabilization: 120s
```

All fields and defaults are in [the API types](api/v1alpha1/consumerautoscaler_types.go). Use one autoscaler per Deployment, and do not also point an HPA or KEDA at it.

```bash
make docker-build IMG=<registry>/kafka-lag-autoscaler:dev
make deploy IMG=<registry>/kafka-lag-autoscaler:dev
kubectl apply -f config/samples/autoscaling_v1alpha1_consumerautoscaler.yaml
```

Status shows what the operator saw and why it decided what it did:

- `partitions`, `totalLag`, `lagSeconds`, `produceRate`, `consumeRate`, `perReplicaRate`, `reason`;
- the `Ready` condition (false when Kafka or the target is unreachable);
- the `AbleToScale` condition (`Stabilizing` while a window holds a change back).

Every scale emits a `Scaled` event.

### Metrics and dashboard

The manager exports these through controller-runtime's metrics endpoint:

- `kafka_autoscaler_lag_messages`, `_lag_seconds`, `_produce_rate`, `_consume_rate`, `_per_replica_rate`;
- `_partitions`, `_current_replicas`, `_desired_replicas`, `_recommended_replicas`;
- `_scale_events_total{direction}`, `_lag_read_errors_total`.

[`config/prometheus`](config/prometheus) has the ServiceMonitor and [`config/grafana`](config/grafana/kafka-autoscaler-dashboard.json) a Grafana dashboard. The demo consumer exports `demo_consumer_end_to_end_seconds`, the time from produce to processing.

## Repository

| path | what |
|---|---|
| `api/v1alpha1` | the `ConsumerAutoscaler` CRD |
| `internal/scaler` | the decision function and its unit tests |
| `internal/controller` | the reconciler (envtest specs with a fake lag source and clock), Prometheus metrics |
| `internal/kafka` | lag from log-end and committed offsets (franz-go `kadm`), integration test against a broker |
| `internal/sim`, `cmd/simulate` | the simulator and the policy comparison |
| `cmd/demo-consumer` | rate-limited consumer used as the benchmark workload |
| `cmd/bench-recorder`, `cmd/bench-report`, `cmd/plot` | benchmark recording, summary table, SVG charts |
| `bench/` | kind setup, Strimzi/KEDA/operator manifests, k6 script, run script |

## Development

```bash
make test                                        # unit + envtest (downloads kube-apiserver/etcd)
docker run -d -p 9092:9092 apache/kafka:3.9.1
KAFKA_BOOTSTRAP=localhost:9092 go test ./internal/kafka   # lag reader against a real broker
go run ./cmd/simulate                            # policy comparison
make lint
bench/setup.sh && bench/run.sh operator          # needs docker, kind, kubectl, helm
```

CI runs lint, the tests with a Kafka service container, image builds, Kubebuilder's kind e2e test and the benchmark.

## License

Apache 2.0
