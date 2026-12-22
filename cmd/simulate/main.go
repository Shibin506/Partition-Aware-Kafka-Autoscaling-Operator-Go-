// Command simulate compares autoscaling policies on a bursty Kafka trace.
//
//	go run ./cmd/simulate                        # daily curve with bursts
//	go run ./cmd/simulate -scenario bursty       # bursts every few minutes
//	go run ./cmd/simulate -csv out.csv           # also per-second series
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/Shibin506/kafka-lag-autoscaler/internal/scaler"
	"github.com/Shibin506/kafka-lag-autoscaler/internal/sim"
)

func main() {
	var (
		scenario = flag.String("scenario", "diurnal",
			"diurnal (a day compressed into the trace, with bursts) or bursty (steady base, burst every 1.5-3 min)")
		minutes    = flag.Int("minutes", 120, "length of the trace")
		low        = flag.Float64("low", 2000, "diurnal: lowest base rate, messages/s")
		base       = flag.Float64("base", 20000, "diurnal: highest base rate; bursty: the base rate (messages/s)")
		peak       = flag.Float64("peak", 50000, "burst produce rate, messages/s")
		partitions = flag.Int("partitions", 12, "topic partitions")
		perPod     = flag.Float64("per-pod", 5000, "messages/s one consumer processes")
		startup    = flag.Duration("startup", 5*time.Second, "pod start-up delay")
		rebalance  = flag.Duration("rebalance", 2*time.Second, "consumption pause per group rebalance")
		seed       = flag.Int64("seed", 1, "trace seed")
		poll       = flag.Duration("poll", 5*time.Second, "operator poll interval")
		csvPath    = flag.String("csv", "", "write per-second series for every policy here")
	)
	flag.Parse()

	P := int32(*partitions)
	var trace []float64
	switch *scenario {
	case "diurnal":
		trace = sim.DiurnalTrace(*minutes*60, *minutes*60, *low, *base, *peak, 240, 480, 0.05, *seed)
	case "bursty":
		trace = sim.BurstTrace(*minutes*60, *base, *peak, 0.05, *seed)
	default:
		fmt.Fprintln(os.Stderr, "unknown scenario", *scenario)
		os.Exit(2)
	}
	cluster := sim.Cluster{Partitions: P, PerConsumer: *perPod, StartupDelay: *startup,
		RebalancePause: *rebalance, InitialPods: 3}

	// Fixed: the smallest efficient count that covers the peak.
	fixed := int32(0)
	for _, n := range scaler.EfficientCounts(P) {
		if scaler.Capacity(n, P, *perPod, true) >= *peak {
			fixed = n
			break
		}
	}
	if fixed == 0 {
		fixed = P
	}

	lagThreshold := int64(*perPod) // KEDA's usual starting point: one pod per second of a pod's work
	policies := []sim.Autoscaler{
		sim.Fixed{N: fixed},
		&sim.KEDA{Label: "keda (300s window)", LagThreshold: lagThreshold, MinReplicas: 1, MaxReplicas: P,
			Stabilization: 300 * time.Second},
		&sim.KEDA{Label: "keda (30s window)", LagThreshold: lagThreshold, MinReplicas: 1, MaxReplicas: P,
			Stabilization: 30 * time.Second},
		&sim.Operator{Label: "operator", Every: *poll, Policy: scaler.Policy{
			MinReplicas: 1, MaxReplicas: P, TargetLagSeconds: 5, TargetUtilization: 0.7, LagPerReplica: lagThreshold,
			ScaleDownStabilization: 120 * time.Second,
			PartitionEfficient:     true,
		}},
	}

	fmt.Printf("scenario %s: %d min, base up to %.0f msg/s, bursts to %.0f msg/s; %d partitions, %.0f msg/s per pod, "+
		"%s start-up, %s rebalance pause\n\n", *scenario, *minutes, *base, *peak, P, *perPod, *startup, *rebalance)
	fmt.Printf("%-20s %8s %8s %9s %8s %8s %7s %6s %10s\n",
		"policy", "avg pods", "max pods", "max lag s", "p99 lag", "s > 5s", "events", "flaps", "vs fixed")
	results := make([]sim.Result, 0, len(policies))
	var fixedPods float64
	for _, a := range policies {
		r := sim.Run(cluster, trace, a)
		if r.Policy == "fixed" {
			fixedPods = r.AvgPods
		}
		results = append(results, r)
		fmt.Printf("%-20s %8.2f %8d %9s %8s %8d %7d %6d %+9.0f%%\n", r.Policy, r.AvgPods, r.MaxPods,
			secs(r.MaxLagSeconds), secs(r.P99LagSeconds), r.SecondsOverSLO, r.ScaleEvents, r.Flaps,
			100*(r.AvgPods/fixedPods-1))
	}

	if *csvPath != "" {
		f, err := os.Create(*csvPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		w := csv.NewWriter(f)
		_ = w.Write([]string{"policy", "t", "produce", "lag", "lag_seconds", "pods", "ready"})
		for _, r := range results {
			for _, p := range r.Series {
				_ = w.Write([]string{r.Policy, strconv.Itoa(p.T), f0(p.Produce), f0(p.Lag),
					strconv.FormatFloat(p.LagSeconds, 'f', 2, 64), strconv.Itoa(int(p.Pods)), strconv.Itoa(int(p.Ready))})
			}
		}
		w.Flush()
		_ = f.Close()
	}
}

func secs(v float64) string {
	if math.IsInf(v, 1) {
		return "inf"
	}
	return strconv.FormatFloat(v, 'f', 1, 64)
}

func f0(v float64) string { return strconv.FormatFloat(v, 'f', 0, 64) }
