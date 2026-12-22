package scaler

import (
	"math"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

func policy() Policy {
	return Policy{
		MinReplicas: 1, MaxReplicas: 50,
		TargetLagSeconds: 5, LagPerReplica: 1000,
		ScaleUpCooldown: 15 * time.Second, ScaleDownStabilization: 120 * time.Second,
		PartitionEfficient: true,
	}
}

func TestEfficientCounts(t *testing.T) {
	cases := map[int32][]int32{
		1:  {1},
		6:  {1, 2, 3, 6},
		12: {1, 2, 3, 4, 6, 12},
		10: {1, 2, 3, 4, 5, 10},
		24: {1, 2, 3, 4, 5, 6, 8, 12, 24},
	}
	for p, want := range cases {
		got := EfficientCounts(p)
		if len(got) != len(want) {
			t.Fatalf("P=%d: got %v want %v", p, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("P=%d: got %v want %v", p, got, want)
			}
		}
	}
}

func TestCapacityModel(t *testing.T) {
	// 12 partitions, 1000 msg/s per consumer.
	for _, tc := range []struct {
		n    int32
		want float64
	}{{1, 1000}, {4, 4000}, {5, 4000}, {6, 6000}, {7, 6000}, {12, 12000}, {20, 12000}} {
		if got := Capacity(tc.n, 12, 1000, true); got != tc.want {
			t.Errorf("n=%d: capacity %v want %v", tc.n, got, tc.want)
		}
	}
	if got := Capacity(5, 12, 1000, false); got != 5000 {
		t.Errorf("naive model: %v", got)
	}
}

func TestTargetUtilizationLeavesHeadroom(t *testing.T) {
	p := policy()
	p.PerReplicaRate = 1000
	p.TargetUtilization = 0.8
	// Need 3500 msg/s; at 80% that is 4375, beyond 4 consumers' 4000: 6.
	d, _ := Decide(p, Observation{Now: t0, Partitions: 12, Current: 2, Lag: 0,
		ProduceRate: 3500, ConsumeRate: 3500, RatesKnown: true}, State{})
	if d.Replicas != 6 {
		t.Fatalf("want 6, got %d (%s)", d.Replicas, d.Reason)
	}
}

func TestPartitionCap(t *testing.T) {
	p := policy()
	p.PerReplicaRate = 100
	d, _ := Decide(p, Observation{Now: t0, Partitions: 8, Current: 2, Lag: 1_000_000,
		ProduceRate: 50_000, ConsumeRate: 200, RatesKnown: true}, State{})
	if d.Replicas != 8 {
		t.Fatalf("want 8 (partition cap), got %d: %s", d.Replicas, d.Reason)
	}
	p.MaxReplicas = 3
	d, _ = Decide(p, Observation{Now: t0, Partitions: 8, Current: 2, Lag: 1_000_000,
		ProduceRate: 50_000, RatesKnown: true}, State{})
	if d.Replicas != 3 {
		t.Fatalf("want maxReplicas 3, got %d", d.Replicas)
	}
}

func TestRateBasedSizingPicksEfficientCount(t *testing.T) {
	p := policy()
	p.PerReplicaRate = 1000
	// 12 partitions; need 4500 msg/s. 5 consumers give only 4000 (k=3),
	// 6 give 6000, so 6, never 5.
	d, _ := Decide(p, Observation{Now: t0, Partitions: 12, Current: 2, Lag: 2500,
		ProduceRate: 4000, ConsumeRate: 2000, RatesKnown: true}, State{})
	if d.Replicas != 6 {
		t.Fatalf("want 6, got %d (%s)", d.Replicas, d.Reason)
	}
	// Need 3500: 4 consumers (k=3) give 4000.
	d, _ = Decide(p, Observation{Now: t0, Partitions: 12, Current: 2, Lag: 0,
		ProduceRate: 3500, ConsumeRate: 3500, RatesKnown: true}, State{})
	if d.Replicas != 4 {
		t.Fatalf("want 4, got %d (%s)", d.Replicas, d.Reason)
	}
	// Without the partition model the naive answer is 5.
	p.PartitionEfficient = false
	d, _ = Decide(p, Observation{Now: t0, Partitions: 12, Current: 2, Lag: 2500,
		ProduceRate: 4000, ConsumeRate: 2000, RatesKnown: true}, State{})
	if d.Replicas != 5 {
		t.Fatalf("naive: want 5, got %d", d.Replicas)
	}
}

func TestFallbackLagRule(t *testing.T) {
	p := policy()
	d, _ := Decide(p, Observation{Now: t0, Partitions: 12, Current: 1, Lag: 4500}, State{})
	// ceil(4500/1000)=5, but on 12 partitions 5 consumers leave the busiest
	// with 3 partitions, exactly like 4: round down to 4.
	if d.Replicas != 4 || !math.IsNaN(d.LagSeconds) {
		t.Fatalf("want 4 and unknown lag-seconds, got %d %v", d.Replicas, d.LagSeconds)
	}
}

func TestNeverZeroWhileTrafficFlowsWithUnknownRate(t *testing.T) {
	p := policy()
	p.MinReplicas = 0
	p.ScaleDownStabilization = 0
	// Pods not ready yet, so nothing can be learned from the rates.
	d, _ := Decide(p, Observation{Now: t0, Partitions: 12, Current: 4, Ready: 0, Lag: 0,
		ProduceRate: 3000, ConsumeRate: 3000, RatesKnown: true}, State{})
	if d.Replicas != 1 {
		t.Fatalf("want 1, got %d", d.Replicas)
	}
}

func TestIdleGoesToMin(t *testing.T) {
	p := policy()
	p.MinReplicas = 0
	p.ScaleDownStabilization = 0
	d, _ := Decide(p, Observation{Now: t0, Partitions: 12, Current: 3, Lag: 0,
		ProduceRate: 0, ConsumeRate: 0, RatesKnown: true}, State{})
	if d.Replicas != 0 {
		t.Fatalf("want 0, got %d", d.Replicas)
	}
}

func TestLearnsRate(t *testing.T) {
	p := policy()
	// Keeping up: 4 consumers (k=3 on 12 partitions, 4 effective) handle
	// 4000 msg/s, so each can do at least 1000. Sized from that bound.
	d, s := Decide(p, Observation{Now: t0, Partitions: 12, Current: 4, Ready: 4, Lag: 10,
		ProduceRate: 4000, ConsumeRate: 4000, RatesKnown: true}, State{})
	if s.LearnedRate != 0 || s.RateLowerBound != 1000 || d.PerReplicaRate != 1000 {
		t.Fatalf("lower bound: %+v %v", s, d.PerReplicaRate)
	}
	// Saturated: 5 consumers on 12 partitions behave like 4 consumers.
	d, s = Decide(p, Observation{Now: t0.Add(20 * time.Second), Partitions: 12, Current: 5, Ready: 5, Lag: 50_000,
		ProduceRate: 6000, ConsumeRate: 6000, RatesKnown: true}, s)
	if s.LearnedRate != 1500 || d.PerReplicaRate != 1500 {
		t.Fatalf("want per-replica 1500, got %v", s.LearnedRate)
	}
	// need = 6000 + 50000/5 = 16000; only 12 consumers (18000) cover it.
	if d.Replicas != 12 {
		t.Fatalf("want 12, got %d (%s)", d.Replicas, d.Reason)
	}
	// Not all replicas ready right after a scale: no learning.
	_, s2 := Decide(p, Observation{Now: t0.Add(25 * time.Second), Partitions: 12, Current: 12, Ready: 8, Lag: 50_000,
		ProduceRate: 6000, ConsumeRate: 3000, RatesKnown: true}, s)
	if s2.LearnedRate != 1500 {
		t.Fatalf("learned with pods not ready: %v", s2.LearnedRate)
	}
	// Still 8 of 12 ready long after the scale (pods that cannot be
	// scheduled): learn from the 8 that consume. 8 consumers on 12
	// partitions behave like 6, so 24000 msg/s is 4000 each.
	s3 := s2
	s3.LastScale = t0
	_, s3 = Decide(p, Observation{Now: t0.Add(2 * time.Minute), Partitions: 12, Current: 12, Ready: 8, Lag: 50_000,
		ProduceRate: 30_000, ConsumeRate: 24_000, RatesKnown: true}, s3)
	if want := 0.5*4000 + 0.5*1500; math.Abs(s3.LearnedRate-want) > 1e-9 {
		t.Fatalf("settled, not all ready: got %v want %v", s3.LearnedRate, want)
	}
	// Saturated samples move the estimate up quickly...
	_, s = Decide(p, Observation{Now: t0.Add(30 * time.Second), Partitions: 12, Current: 12, Ready: 12, Lag: 50_000,
		ProduceRate: 6000, ConsumeRate: 30_000, RatesKnown: true}, s)
	if want := 0.5*2500 + 0.5*1500; math.Abs(s.LearnedRate-want) > 1e-9 {
		t.Fatalf("up: got %v want %v", s.LearnedRate, want)
	}
	// ...and down slowly (a rebalance pause looks like a slow consumer).
	_, s = Decide(p, Observation{Now: t0.Add(35 * time.Second), Partitions: 12, Current: 12, Ready: 12, Lag: 50_000,
		ProduceRate: 6000, ConsumeRate: 12_000, RatesKnown: true}, s)
	if want := 0.05*1000 + 0.95*2000; math.Abs(s.LearnedRate-want) > 1e-9 {
		t.Fatalf("down: got %v want %v", s.LearnedRate, want)
	}
}

func TestScaleUpCooldown(t *testing.T) {
	p := policy()
	s := State{LastScale: t0}
	d, s := Decide(p, Observation{Now: t0.Add(10 * time.Second), Partitions: 12, Current: 2, Lag: 9000}, s)
	// ceil(9000/1000)=9 -> 6 (each consumer 2 partitions either way).
	if d.Replicas != 2 || d.Recommended != 6 {
		t.Fatalf("cooldown: want hold at 2 (recommended 6), got %d/%d", d.Replicas, d.Recommended)
	}
	d, _ = Decide(p, Observation{Now: t0.Add(16 * time.Second), Partitions: 12, Current: 2, Lag: 9000}, s)
	if d.Replicas != 6 {
		t.Fatalf("after cooldown: want 6, got %d", d.Replicas)
	}
}

func TestScaleDownWaitsForWindowMax(t *testing.T) {
	p := policy()
	p.PerReplicaRate = 1000
	obs := func(sec int, cur int32, produce float64) Observation {
		return Observation{Now: t0.Add(time.Duration(sec) * time.Second), Partitions: 12,
			Current: cur, Lag: 0, ProduceRate: produce, ConsumeRate: produce, RatesKnown: true}
	}
	var s State
	d, s := Decide(p, obs(0, 1, 11_000), s) // burst: 12
	if d.Replicas != 12 {
		t.Fatalf("burst: %d", d.Replicas)
	}
	d, s = Decide(p, obs(30, 12, 1000), s) // burst over 30 s later: hold
	if d.Replicas != 12 || d.Recommended != 1 {
		t.Fatalf("dip: want hold 12 (rec 1), got %d (rec %d)", d.Replicas, d.Recommended)
	}
	d, s = Decide(p, obs(60, 12, 3500), s) // still inside window: hold
	if d.Replicas != 12 {
		t.Fatalf("window: %d", d.Replicas)
	}
	d, s = Decide(p, obs(125, 12, 3500), s) // burst rec (t=0) left the window; max(rec t=30..125)=4
	if d.Replicas != 4 {
		t.Fatalf("after window: want 4, got %d (%s)", d.Replicas, d.Reason)
	}
	d, _ = Decide(p, obs(140, 4, 500), s) // a 4 from t=60 and t=125 is still in the window
	if d.Replicas != 4 {
		t.Fatalf("want hold at 4, got %d", d.Replicas)
	}
}

func TestMaxScaleDownStep(t *testing.T) {
	p := policy()
	p.ScaleDownStabilization = 0
	p.MaxScaleDownStep = 2
	d, _ := Decide(p, Observation{Now: t0, Partitions: 12, Current: 12, Lag: 0,
		ProduceRate: 0, RatesKnown: true}, State{})
	if d.Replicas != 10 {
		t.Fatalf("want 10, got %d", d.Replicas)
	}
}

func TestComesDownWhenPartitionsShrink(t *testing.T) {
	p := policy()
	p.ScaleDownStabilization = 0
	d, _ := Decide(p, Observation{Now: t0, Partitions: 6, Current: 12, Lag: 100_000}, State{})
	if d.Replicas != 6 {
		t.Fatalf("want 6, got %d", d.Replicas)
	}
}

func TestLagSeconds(t *testing.T) {
	d, _ := Decide(policy(), Observation{Now: t0, Partitions: 12, Current: 4, Lag: 20_000,
		ProduceRate: 5000, ConsumeRate: 4000, RatesKnown: true}, State{})
	if d.LagSeconds != 5 {
		t.Fatalf("want 5 s, got %v", d.LagSeconds)
	}
}
