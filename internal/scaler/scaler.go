// Package scaler decides how many consumer replicas a Kafka consumer group
// needs. It is pure: no Kafka, no Kubernetes, no clock. The controller and
// the simulator both call Decide.
//
// The model. A topic has P partitions; a consumer group spreads them over n
// consumers, so the busiest consumer owns k = ceil(P/n) partitions. If one
// consumer can process c messages per second and partitions carry equal
// load, the busiest consumer limits each partition to c/k, and the group
// processes P*c/k messages per second. Two things follow:
//
//   - n > P adds nothing (k stays 1): the partition count caps replicas.
//   - Only counts n = ceil(P/k) are worth paying for. With P=12, n=5 gives
//     k=3, the same as n=4, so the fifth pod adds no throughput.
//
// The group must keep up with the incoming rate and also drain its current
// lag within TargetLagSeconds, so it needs
//
//	produceRate + lag/TargetLagSeconds
//
// messages per second, divided by TargetUtilization to leave headroom for
// rebalance pauses and noise, and Decide picks the smallest n that
// provides it.
// Until c is known (no fixed value, not yet learned) it falls back to the
// classic rule of one replica per LagPerReplica messages of lag.
//
// Stabilization: scale-downs go only to the highest recommendation within
// the ScaleDownStabilization window, so a short dip between (or inside)
// bursts does not remove pods the burst still needs. Scale-ups are not
// delayed by default, because lag grows faster than pods start; an
// optional ScaleUpCooldown spaces them out.
package scaler

import (
	"fmt"
	"math"
	"time"
)

// Policy is the scaling configuration.
type Policy struct {
	MinReplicas int32
	MaxReplicas int32

	TargetLagSeconds float64
	// Fraction of capacity to plan for (0.8 keeps 20% headroom); 0 means 1.
	TargetUtilization float64
	// Fixed per-replica capacity in messages/second; 0 means learn it.
	PerReplicaRate float64
	LagPerReplica  int64

	ScaleUpCooldown        time.Duration
	ScaleDownStabilization time.Duration
	MaxScaleDownStep       int32

	PartitionEfficient bool
}

// Observation is one reading of the consumer group.
type Observation struct {
	Now        time.Time
	Partitions int32
	Current    int32
	// Replicas that are ready (consuming). Learning waits until all are,
	// or until readySettle has passed since the last scale (see learn).
	Ready int32
	Lag   int64
	// Rates in messages/second over the last poll interval. RatesKnown is
	// false on the first reading, when there is no previous sample.
	ProduceRate float64
	ConsumeRate float64
	RatesKnown  bool
}

// Recommendation is a desired replica count at a point in time.
type Recommendation struct {
	Time     time.Time
	Replicas int32
}

// State is what Decide remembers between calls. The controller stores it in
// the resource's status.
type State struct {
	LastScale       time.Time
	Recommendations []Recommendation
	// Learned messages/second for one consumer, from saturated samples
	// (exponentially weighted).
	LearnedRate float64
	// Largest rate per consumer seen while the group kept up: a lower
	// bound used until LearnedRate exists.
	RateLowerBound float64
}

// Decision is the outcome of one call.
type Decision struct {
	// Replicas to set now (may equal Observation.Current).
	Replicas int32
	// What the group needs before stabilization.
	Recommended int32
	// Lag divided by the consume rate (or produce rate when nothing is
	// being consumed); NaN when unknown.
	LagSeconds float64
	// Per-replica capacity used for the decision; 0 when unknown.
	PerReplicaRate float64
	Reason         string
}

// Two kinds of evidence about the per-replica rate c, both taken only when
// every replica is ready, or when some have stayed unready for readySettle
// after the last scale (pods that cannot be scheduled, for example); the
// group has then settled on the ready ones, and those are counted:
//
//   - Saturated (at least saturatedLagSeconds and saturatedMinLag of lag):
//     the group runs flat out, so consume rate / effective consumers
//     measures c. Start-up and rebalance pauses can only make a sample
//     lower, so the estimate moves up faster than down.
//   - Keeping up (lag below saturatedMinLag): the group handles the produce
//     rate, so c is at least that rate / effective consumers. The largest
//     such bound is used until a saturated sample exists. It never
//     under-provisions, at the price of more replicas until the first
//     saturation.
const (
	saturatedLagSeconds = 1.0
	saturatedMinLag     = 100
	learnWeightUp       = 0.5
	learnWeightDown     = 0.05
	readySettle         = 60 * time.Second
)

// Decide returns the replica count for this observation and the new state.
func Decide(p Policy, o Observation, s State) (Decision, State) {
	d := Decision{LagSeconds: lagSeconds(o)}
	partitions := max(o.Partitions, 1)
	upper := min(p.MaxReplicas, partitions)
	lower := min(p.MinReplicas, upper)

	s = learn(p, o, s, partitions)
	rate := p.PerReplicaRate
	if rate <= 0 {
		rate = s.LearnedRate
	}
	if rate <= 0 {
		rate = s.RateLowerBound
	}
	d.PerReplicaRate = rate

	want, reason := needed(p, o, rate, partitions)
	if want > upper || (want == upper && upper < p.MaxReplicas && wantsMore(p, o, rate, partitions, upper)) {
		want = upper
		reason += fmt.Sprintf("; capped at %d (min of maxReplicas and partitions)", upper)
	}
	want = max(want, lower)
	d.Recommended = want

	var hold string
	d.Replicas, hold, s = stabilize(p, o, s, want)
	d.Reason = reason + hold
	return d, s
}

// lagSeconds is lag over the consume rate (or the produce rate when
// nothing is consumed); NaN when unknown.
func lagSeconds(o Observation) float64 {
	switch {
	case !o.RatesKnown:
		return math.NaN()
	case o.ConsumeRate > 0:
		return float64(o.Lag) / o.ConsumeRate
	case o.ProduceRate > 0:
		return float64(o.Lag) / o.ProduceRate
	case o.Lag == 0:
		return 0
	}
	return math.NaN()
}

// learn updates the per-replica rate estimates (see the constants above).
func learn(p Policy, o Observation, s State, partitions int32) State {
	if !o.RatesKnown || o.Current <= 0 || o.Ready <= 0 || o.ConsumeRate <= 0 {
		return s
	}
	consumers := o.Current
	if o.Ready < o.Current {
		if o.Now.Sub(s.LastScale) < readySettle {
			return s // still starting or rebalancing
		}
		consumers = o.Ready
	}
	sample := o.ConsumeRate / effectiveConsumers(consumers, partitions, p.PartitionEfficient)
	switch {
	case o.Lag >= saturatedMinLag && float64(o.Lag) >= saturatedLagSeconds*o.ConsumeRate:
		switch {
		case s.LearnedRate == 0:
			s.LearnedRate = sample
		case sample > s.LearnedRate:
			s.LearnedRate = learnWeightUp*sample + (1-learnWeightUp)*s.LearnedRate
		default:
			s.LearnedRate = learnWeightDown*sample + (1-learnWeightDown)*s.LearnedRate
		}
	case o.Lag < saturatedMinLag && sample > s.RateLowerBound:
		s.RateLowerBound = sample
	}
	return s
}

// needed is how many replicas the group needs, before limits and
// stabilization, and why.
func needed(p Policy, o Observation, rate float64, partitions int32) (int32, string) {
	switch {
	case o.Lag == 0 && (!o.RatesKnown || o.ProduceRate == 0):
		return 0, "idle"
	case rate > 0 && o.RatesKnown:
		need := o.ProduceRate + float64(o.Lag)/p.TargetLagSeconds
		util := utilization(p)
		return replicasFor(need/util, rate, partitions, p.PartitionEfficient),
			fmt.Sprintf("need %.0f msg/s at %.0f msg/s per replica, %.0f%% utilization", need, rate, util*100)
	case o.Lag == 0:
		// Messages arrive and the group keeps up, but its capacity is not
		// known yet. Fall back towards one replica (never zero while traffic
		// flows), through the usual scale-down stabilization; the next
		// saturation teaches the per-replica rate.
		return 1, "keeping up; per-replica rate not learned yet"
	}
	per := max(p.LagPerReplica, 1)
	want := int32(min((o.Lag+per-1)/per, int64(partitions)+1))
	if p.PartitionEfficient {
		want = efficient(want, partitions)
	}
	return want, fmt.Sprintf("lag %d at %d per replica (rate not learned yet)", o.Lag, per)
}

// stabilize applies the scale-up cooldown and the scale-down window. It
// returns the replicas to set, a note when it holds back, and the state.
func stabilize(p Policy, o Observation, s State, want int32) (int32, string, State) {
	s.Recommendations = append(prune(s.Recommendations, o.Now.Add(-p.ScaleDownStabilization)),
		Recommendation{Time: o.Now, Replicas: want})
	target := want
	switch {
	case want > o.Current:
		if !s.LastScale.IsZero() && o.Now.Sub(s.LastScale) < p.ScaleUpCooldown {
			return o.Current, "; holding: scale-up cooldown", s
		}
	case want < o.Current:
		for _, r := range s.Recommendations {
			target = max(target, r.Replicas)
		}
		if p.MaxScaleDownStep > 0 && o.Current-target > p.MaxScaleDownStep {
			target = o.Current - p.MaxScaleDownStep
		}
		if target >= o.Current {
			return o.Current, "; holding: scale-down stabilization", s
		}
	default:
		return o.Current, "", s
	}
	s.LastScale = o.Now
	return target, "", s
}

func utilization(p Policy) float64 {
	if p.TargetUtilization <= 0 || p.TargetUtilization > 1 {
		return 1
	}
	return p.TargetUtilization
}

// wantsMore reports whether the group needs more than upper replicas can
// give, i.e. the partition count is what limits it.
func wantsMore(p Policy, o Observation, rate float64, partitions, upper int32) bool {
	if rate > 0 && o.RatesKnown {
		need := o.ProduceRate + float64(o.Lag)/p.TargetLagSeconds
		return Capacity(upper, partitions, rate, p.PartitionEfficient)*utilization(p) < need
	}
	per := max(p.LagPerReplica, 1)
	return (o.Lag+per-1)/per > int64(upper)
}

// Capacity of n consumers on P partitions at c messages/second each.
func Capacity(n, partitions int32, c float64, partitionEfficient bool) float64 {
	return effectiveConsumers(n, partitions, partitionEfficient) * c
}

// effectiveConsumers is how many consumers' worth of throughput n consumers
// deliver: P/ceil(P/n) under the partition model, min(n, P) otherwise.
func effectiveConsumers(n, partitions int32, partitionEfficient bool) float64 {
	if n <= 0 {
		return 0
	}
	if n > partitions {
		n = partitions
	}
	if !partitionEfficient {
		return float64(n)
	}
	k := (partitions + n - 1) / n
	return float64(partitions) / float64(k)
}

// replicasFor is the smallest n in [1, P] whose capacity covers need, or P.
func replicasFor(need, c float64, partitions int32, partitionEfficient bool) int32 {
	for n := int32(1); n <= partitions; n++ {
		if Capacity(n, partitions, c, partitionEfficient) >= need {
			if partitionEfficient {
				return efficient(n, partitions)
			}
			return n
		}
	}
	return partitions
}

// efficient is the smallest replica count with the same busiest-consumer
// load as n: ceil(P / ceil(P/n)).
func efficient(n, partitions int32) int32 {
	if n <= 0 {
		return 0
	}
	if n >= partitions {
		return partitions
	}
	k := (partitions + n - 1) / n
	return (partitions + k - 1) / k
}

// EfficientCounts lists the replica counts worth running for P partitions.
func EfficientCounts(partitions int32) []int32 {
	var out []int32
	for n := int32(1); n <= partitions; n++ {
		if efficient(n, partitions) == n {
			out = append(out, n)
		}
	}
	return out
}

func prune(recs []Recommendation, after time.Time) []Recommendation {
	out := recs[:0:0]
	for _, r := range recs {
		if r.Time.After(after) {
			out = append(out, r)
		}
	}
	return out
}
