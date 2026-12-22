package sim

import (
	"testing"
	"time"

	"github.com/Shibin506/kafka-lag-autoscaler/internal/scaler"
)

var cluster = Cluster{Partitions: 12, PerConsumer: 5000, StartupDelay: 5 * time.Second,
	RebalancePause: 2 * time.Second, InitialPods: 3}

func operator() *Operator {
	return &Operator{Every: 5 * time.Second, Policy: scaler.Policy{
		MinReplicas: 1, MaxReplicas: 12, TargetLagSeconds: 5, TargetUtilization: 0.7,
		LagPerReplica: 5000, ScaleDownStabilization: 120 * time.Second, PartitionEfficient: true,
	}}
}

func keda(window time.Duration) *KEDA {
	return &KEDA{LagThreshold: 5000, MinReplicas: 1, MaxReplicas: 12, Stabilization: window}
}

// The claims in the README, checked on several seeds of the daily-curve
// scenario. They are about this simulator; bench/ checks them on a cluster.
func TestDiurnalComparison(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		tr := DiurnalTrace(7200, 7200, 2000, 20000, 50000, 240, 480, 0.05, seed)
		fixed := Run(cluster, tr, Fixed{N: 12})
		op := Run(cluster, tr, operator())
		k300 := Run(cluster, tr, keda(300*time.Second))
		k30 := Run(cluster, tr, keda(30*time.Second))

		if op.AvgPods > 0.75*fixed.AvgPods {
			t.Errorf("seed %d: operator %.2f pods vs fixed %.2f: want at least 25%% fewer", seed, op.AvgPods, fixed.AvgPods)
		}
		if op.AvgPods >= k300.AvgPods {
			t.Errorf("seed %d: operator %.2f pods, KEDA(300s) %.2f", seed, op.AvgPods, k300.AvgPods)
		}
		if op.P99LagSeconds > 6 || op.MaxLagSeconds > 12 {
			t.Errorf("seed %d: operator lag p99 %.0f s, max %.0f s", seed, op.P99LagSeconds, op.MaxLagSeconds)
		}
		if op.MaxLagSeconds >= k300.MaxLagSeconds || op.SecondsOverSLO*5 > k300.SecondsOverSLO {
			t.Errorf("seed %d: operator max lag %.0f s / %d s over SLO; KEDA(300s) %.0f s / %d s",
				seed, op.MaxLagSeconds, op.SecondsOverSLO, k300.MaxLagSeconds, k300.SecondsOverSLO)
		}
		if op.Flaps*10 > k30.Flaps || op.Rebalances*3 > k30.Rebalances {
			t.Errorf("seed %d: operator %d flaps / %d rebalances; KEDA(30s) %d / %d",
				seed, op.Flaps, op.Rebalances, k30.Flaps, k30.Rebalances)
		}
		if op.Unprocessed > 0.5 && op.Series[len(op.Series)-1].LagSeconds > 10 {
			t.Errorf("seed %d: operator ended behind", seed)
		}
		t.Logf("seed %d: pods fixed %.2f keda300 %.2f keda30 %.2f operator %.2f | max lag keda300 %.0f operator %.0f | flaps keda30 %d keda300 %d operator %d",
			seed, fixed.AvgPods, k300.AvgPods, k30.AvgPods, op.AvgPods, k300.MaxLagSeconds, op.MaxLagSeconds, k30.Flaps, k300.Flaps, op.Flaps)
	}
}

func TestNeverAbovePartitions(t *testing.T) {
	tr := BurstTrace(1800, 40000, 200000, 0.05, 3)
	r := Run(cluster, tr, operator())
	if r.MaxPods > cluster.Partitions {
		t.Fatalf("max pods %d > partitions", r.MaxPods)
	}
}

func TestFixedMatchesCapacity(t *testing.T) {
	// 4 pods on 12 partitions at 5000 msg/s each = 20000 msg/s.
	tr := make([]float64, 600)
	for i := range tr {
		tr[i] = 20000
	}
	if r := Run(Cluster{Partitions: 12, PerConsumer: 5000, InitialPods: 4}, tr, Fixed{N: 4}); r.MaxLagSeconds > 1 {
		t.Fatalf("4 pods should keep up with 20000 msg/s, max lag %.0f", r.MaxLagSeconds)
	}
	// 5 pods are no faster than 4 on 12 partitions: 25000 msg/s falls behind.
	for i := range tr {
		tr[i] = 22000
	}
	if r := Run(Cluster{Partitions: 12, PerConsumer: 5000, InitialPods: 5}, tr, Fixed{N: 5}); r.MaxLagSeconds < 30 {
		t.Fatalf("5 pods on 12 partitions should fall behind 22000 msg/s, max lag %.0f", r.MaxLagSeconds)
	}
}
