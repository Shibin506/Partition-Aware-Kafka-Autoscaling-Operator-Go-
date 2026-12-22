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

#### Results (CI, 4-vCPU GitHub runner, 20 min of load per policy)

[Run 3](docs/bench/run-3/) is the first run in which every policy completed on a cluster with room for all 12 workers. Each policy got the same k6 schedule of 19.07M messages with bursts to 50K msg/s. k6 dropped 0.1–1.1% of it when it fell behind, and caught up in bursts of up to 77K msg/s.

| policy | messages | avg pods | vs fixed | max lag | p99 lag | seconds over 5 s | scale events | flaps* |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| fixed 12 pods | 18.94M | 12.00 | – | 11.5 s | 0.5 s | 1 | 0 | 0 |
| **this operator** | 18.86M | **8.87** | **−26%** | 10.5 s | **3.5 s** | **4** | 10 | 1 |
| KEDA, defaults | 19.01M | 8.93 | −26% | 29.5 s | 25.5 s | 101 | 11 | 0 |
| KEDA, 30 s window | 19.06M | 4.77 | −60% | 27.5 s | 25.5 s | 382 | 42 | 30 |

![benchmark chart](docs/bench/run-3/bench.svg)

What run 3 shows:

- **Against KEDA with defaults:** the same pod count (8.87 vs 8.93), with 7× lower p99 lag (3.5 s vs 25.5 s) and 4 seconds over 5 s of lag instead of 101.
- **Against fixed 12 pods:** 26% fewer pods, for a p99 lag of 3.5 s instead of 0.5 s. The worst moment was about the same (10.5 s vs 11.5 s): even 12 pods fall behind while k6 catches up at 77K msg/s.
- **KEDA with a 30 s window** saves the most pods, but runs ~25 s behind at p99 and flaps 30 times.
- **The operator learned the real consumer capacity** from the bursts: about 4–6K msg/s per pod, against a 5K limit in the demo consumer. It scaled down between bursts and back to the 12-partition cap when a burst arrived.

Compared with the simulator's predictions and the goals:

- **50K msg/s bursts:** reached.
- **Lag under 5 s during bursts:** reached for 99% of the time, not always. Lag went over 5 s for 4 seconds, and the worst was 10.5 s.
- **Pod savings:** 26% fewer than fixed in this run; the simulator predicts 36%.
- **Flapping:** one flap, where the simulator predicts 4 on its longer trace. It scaled 12 → 4 → 3 and went back to 12 when the next burst came 25 s later.
- **Variance:** this is one run on a shared CI runner. The earlier runs below had a different cluster setup, so they are not repeats.

\* a flap is a reversal of scaling direction within 60 s of the previous change.

<details>
<summary>Earlier runs, and what they found</summary>

| run | policy | avg pods | max lag | p99 lag | s over 5 s | flaps |
|---|---|---:|---:|---:|---:|---:|
| 1 | this operator | 8.94 | 32.5 s | 29.5 s | 261 | 3 |
| 1 | KEDA, defaults | 10.20 | 31.5 s | 27.5 s | 256 | 0 |
| 1 | KEDA, 30 s window | 5.26 | 37.5 s | 36.5 s | 408 | 23 |
| [2](docs/bench/run-2/) | this operator | 11.49 | 30.5 s | 28.5 s | 251 | 0 |
| [2](docs/bench/run-2/) | KEDA, defaults | 10.10 | 32.5 s | 27.5 s | 273 | 0 |
| [2](docs/bench/run-2/) | KEDA, 30 s window | 5.33 | 46.5 s | 43.5 s | 441 | 23 |

Both runs lack the fixed baseline, and both had ~30 s of lag under every policy. The cause was the k6 pod's 1-CPU reservation:

- **Fixed baseline:** with 12 workers and Kafka on the one 4-vCPU node, k6 could not be scheduled.
- **Run 2, operator:** 2 of its 12 workers stayed Pending, and the 10 that ran topped out at ~43K msg/s.
- **The operator bug this exposed:** it only learned consumer capacity while every replica was ready, so in run 2 it kept a 436 msg/s start-up estimate and sat at 12 pods.

Fixed for run 3:

- k6 reserves 250m of CPU, with no limit.
- `bench/run.sh` fails fast if k6 can't be scheduled.
- When replicas stay unready for 60 s after a scale, the operator learns from the ready ones.

</details>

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
