// Package sim replays a traffic trace against a consumer group and an
// autoscaling policy, one simulated second at a time. It exists to compare
// policies quickly and repeatably; the kind + Strimzi benchmark (bench/)
// checks the conclusions on a real cluster.
//
// The model:
//   - P partitions with equal load; the produce rate is spread evenly.
//   - A consumer processes up to C messages/second; with n ready consumers
//     the busiest owns k = ceil(P/n) partitions, so each partition drains at
//     most C/k messages/second.
//   - A new pod consumes only after StartupDelay. Every change in the set
//     of ready consumers triggers a group rebalance that pauses all
//     consumption for RebalancePause (eager rebalancing). This is what makes
//     flapping expensive.
//   - Lag in seconds at a tick is the age of the oldest unconsumed message:
//     t - t', where t' is when the message now at the head of the backlog
//     was produced (messages are consumed in order).
package sim

import (
	"math"
	"sort"
	"time"

	"github.com/Shibin506/kafka-lag-autoscaler/internal/scaler"
)

// Cluster describes the consumer group being simulated.
type Cluster struct {
	Partitions     int32
	PerConsumer    float64 // messages/second one consumer can process
	StartupDelay   time.Duration
	RebalancePause time.Duration
	InitialPods    int32
}

// Autoscaler is a scaling policy under test.
type Autoscaler interface {
	Name() string
	// Interval between decisions.
	Interval() time.Duration
	// Decide returns the desired replica count.
	Decide(o scaler.Observation) int32
}

// Result summarises one run.
type Result struct {
	Policy        string
	MaxLagSeconds float64
	P99LagSeconds float64
	// Seconds with lag above SLOSeconds.
	SecondsOverSLO int
	PodSeconds     float64
	AvgPods        float64
	MaxPods        int32
	ScaleEvents    int
	// Changes of scaling direction (up then down, or down then up) less
	// than FlapWindow apart.
	Flaps       int
	Rebalances  int
	Unprocessed float64
	// Per-second series for plotting.
	Series []Point
}

// Point is one simulated second.
type Point struct {
	T          int
	Produce    float64
	Lag        float64
	LagSeconds float64
	Pods       int32
	Ready      int32
}

const (
	// SLOSeconds is the lag target the comparison reports against.
	SLOSeconds = 5.0
	// FlapWindow: a reversal of direction within this time counts as a flap
	// (scaling down in the middle of a burst and straight back up).
	FlapWindow = 60 * time.Second
)

type pod struct{ readyAt int }

// Run simulates trace (messages/second for each second) under a policy.
func Run(c Cluster, trace []float64, a Autoscaler) Result {
	res := Result{Policy: a.Name()}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pods := make([]pod, c.InitialPods)
	startup := int(c.StartupDelay / time.Second)
	pause := int(c.RebalancePause / time.Second)
	interval := int(a.Interval() / time.Second)
	if interval < 1 {
		interval = 1
	}

	backlog := 0.0 // total, spread evenly over partitions
	var produced, consumed float64
	var lastProduced, lastConsumed float64
	lastObs := -1
	pausedUntil := -1
	prevReady := int32(len(pods))
	lastDir, lastDirT := 0, -1_000_000
	lagSecs := make([]float64, 0, len(trace))
	cumProduced := make([]float64, 0, len(trace)) // produced by the end of each second

	for t, rate := range trace {
		// Pods that finish starting join the group.
		ready := int32(0)
		for _, p := range pods {
			if p.readyAt <= t {
				ready++
			}
		}
		if ready != prevReady {
			pausedUntil = t + pause
			res.Rebalances++
			prevReady = ready
		}

		// Produce and consume.
		backlog += rate
		produced += rate
		if t >= pausedUntil && ready > 0 {
			capacity := scaler.Capacity(ready, c.Partitions, c.PerConsumer, true)
			drain := math.Min(backlog, capacity)
			backlog -= drain
			consumed += drain
		}

		cumProduced = append(cumProduced, produced)
		ls := 0.0
		if backlog > 0.5 {
			// First second whose production is not fully consumed.
			i := sort.Search(len(cumProduced), func(i int) bool { return cumProduced[i] > consumed+0.5 })
			ls = float64(t - i)
		}
		lagSecs = append(lagSecs, ls)
		if ls > SLOSeconds {
			res.SecondsOverSLO++
		}
		res.PodSeconds += float64(len(pods))
		if int32(len(pods)) > res.MaxPods {
			res.MaxPods = int32(len(pods))
		}
		res.Series = append(res.Series, Point{T: t, Produce: rate, Lag: backlog, LagSeconds: ls,
			Pods: int32(len(pods)), Ready: ready})

		// Autoscaler decision.
		if t%interval == 0 {
			o := scaler.Observation{
				Now:        start.Add(time.Duration(t) * time.Second),
				Partitions: c.Partitions,
				Current:    int32(len(pods)),
				Ready:      ready,
				Lag:        int64(backlog),
			}
			if lastObs >= 0 {
				dt := float64(t - lastObs)
				o.ProduceRate = (produced - lastProduced) / dt
				o.ConsumeRate = (consumed - lastConsumed) / dt
				o.RatesKnown = true
			}
			lastObs, lastProduced, lastConsumed = t, produced, consumed

			want := a.Decide(o)
			if t == 0 {
				// The starting count, not a scaling decision.
				pods = resize(pods, want, t)
				continue
			}
			if want != int32(len(pods)) {
				dir := 1
				if want < int32(len(pods)) {
					dir = -1
				}
				res.ScaleEvents++
				if lastDir != 0 && dir != lastDir && t-lastDirT < int(FlapWindow/time.Second) {
					res.Flaps++
				}
				lastDir, lastDirT = dir, t
				if want > int32(len(pods)) {
					for i := int32(len(pods)); i < want; i++ {
						pods = append(pods, pod{readyAt: t + startup})
					}
				} else {
					// Remove the newest pods first (those still starting).
					sort.Slice(pods, func(i, j int) bool { return pods[i].readyAt < pods[j].readyAt })
					pods = pods[:want]
				}
			}
		}
	}

	res.Unprocessed = backlog
	res.AvgPods = res.PodSeconds / float64(len(trace))
	sorted := append([]float64(nil), lagSecs...)
	sort.Float64s(sorted)
	if n := len(sorted); n > 0 {
		res.MaxLagSeconds = sorted[n-1]
		res.P99LagSeconds = sorted[int(math.Ceil(0.99*float64(n)))-1]
	}
	return res
}

func resize(pods []pod, n int32, readyAt int) []pod {
	for int32(len(pods)) < n {
		pods = append(pods, pod{readyAt: readyAt})
	}
	return pods[:n]
}

// --- policies -----------------------------------------------------------

// Operator is this project's policy (scaler.Decide).
type Operator struct {
	Policy scaler.Policy
	Every  time.Duration
	state  scaler.State
	Label  string
}

func (o *Operator) Name() string {
	if o.Label != "" {
		return o.Label
	}
	return "operator"
}
func (o *Operator) Interval() time.Duration { return o.Every }
func (o *Operator) Decide(obs scaler.Observation) int32 {
	d, s := scaler.Decide(o.Policy, obs, o.state)
	o.state = s
	return d.Replicas
}

// Fixed keeps a constant replica count.
type Fixed struct{ N int32 }

func (f Fixed) Name() string                    { return "fixed" }
func (f Fixed) Interval() time.Duration         { return time.Second }
func (f Fixed) Decide(scaler.Observation) int32 { return f.N }

// KEDA models a KEDA Kafka ScaledObject driving the Horizontal Pod
// Autoscaler:
//
//   - KEDA reports total lag (capped at lagThreshold x partitions when
//     allowIdleConsumers is false, its default), as an AverageValue metric
//     with target lagThreshold.
//   - The HPA syncs every 15 s: desired = ceil(lag / lagThreshold), skipped
//     within the 10% tolerance.
//   - Scale-up: no stabilization; at most max(100%, 4 pods) per 15 s.
//   - Scale-down: the highest desired count within the stabilization window
//     (300 s by default); at most 100% per 15 s.
type KEDA struct {
	LagThreshold  int64
	MinReplicas   int32
	MaxReplicas   int32
	Stabilization time.Duration
	Label         string
	history       []scaler.Recommendation
}

func (k *KEDA) Name() string {
	if k.Label != "" {
		return k.Label
	}
	return "keda"
}
func (k *KEDA) Interval() time.Duration { return 15 * time.Second }
func (k *KEDA) Decide(o scaler.Observation) int32 {
	lag := o.Lag
	if limit := k.LagThreshold * int64(o.Partitions); lag > limit {
		lag = limit
	}
	cur := o.Current
	desired := int32((lag + k.LagThreshold - 1) / k.LagThreshold)
	if cur > 0 {
		ratio := float64(lag) / (float64(cur) * float64(k.LagThreshold))
		if math.Abs(ratio-1) <= 0.1 {
			desired = cur
		}
	}
	if desired < k.MinReplicas {
		desired = k.MinReplicas
	}
	if desired > k.MaxReplicas {
		desired = k.MaxReplicas
	}
	// Stabilization for scale-down.
	cutoff := o.Now.Add(-k.Stabilization)
	kept := k.history[:0]
	for _, r := range k.history {
		if r.Time.After(cutoff) {
			kept = append(kept, r)
		}
	}
	k.history = append(kept, scaler.Recommendation{Time: o.Now, Replicas: desired})
	if desired < cur {
		for _, r := range k.history {
			if r.Replicas > desired {
				desired = r.Replicas
			}
		}
		if desired > cur {
			desired = cur
		}
	}
	// Rate limits per 15 s period.
	if desired > cur {
		limit := cur * 2
		if cur+4 > limit {
			limit = cur + 4
		}
		if desired > limit {
			desired = limit
		}
	}
	return desired
}
