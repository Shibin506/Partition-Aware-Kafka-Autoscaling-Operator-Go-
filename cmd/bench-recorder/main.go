// Command bench-recorder samples a consumer group and the Deployment that
// runs it once a second and writes CSV (see internal/bench) to stdout.
//
// Lag in seconds is the age of the oldest unconsumed message, worked out
// without reading any messages: the recorder keeps each partition's
// log-end-offset history, so for a committed offset c it knows when the
// end offset first passed c, i.e. when message c arrived.
package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Shibin506/kafka-lag-autoscaler/internal/bench"
	"github.com/Shibin506/kafka-lag-autoscaler/internal/kafka"
)

type sample struct {
	t   float64
	end int64
}

func main() {
	var (
		brokers    = flag.String("brokers", "localhost:9092", "bootstrap servers, comma separated")
		topic      = flag.String("topic", "orders", "topic")
		group      = flag.String("group", "orders-workers", "consumer group")
		namespace  = flag.String("namespace", "default", "namespace of the consumer Deployment")
		deployment = flag.String("deployment", "", "consumer Deployment (empty: do not read replicas)")
		duration   = flag.Duration("duration", 30*time.Minute, "how long to record")
		interval   = flag.Duration("interval", time.Second, "sampling interval")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	var kc client.Client
	if *deployment != "" {
		cfg, err := ctrl.GetConfig()
		if err != nil {
			fail(err)
		}
		if kc, err = client.New(cfg, client.Options{}); err != nil {
			fail(err)
		}
	}

	reader := kafka.NewClientReader()
	defer reader.Close()
	seeds := strings.Split(*brokers, ",")

	w := csv.NewWriter(os.Stdout)
	_ = w.Write(bench.Header)
	w.Flush()

	start := time.Now()
	hist := map[int32][]sample{}
	var prev *kafka.Lag
	var prevT float64
	tick := time.NewTicker(*interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		now := time.Since(start).Seconds()
		lctx, lcancel := context.WithTimeout(ctx, 3*time.Second)
		lag, err := reader.Lag(lctx, seeds, *topic, *group)
		lcancel()
		if err != nil {
			fmt.Fprintln(os.Stderr, "lag:", err)
			continue
		}
		p := bench.Point{T: now, Lag: lag.Total}
		for part, end := range lag.Ends {
			h := hist[part]
			if len(h) == 0 || h[len(h)-1].end != end {
				hist[part] = append(h, sample{now, end})
			}
		}
		for part, c := range lag.Commits {
			if lag.Ends[part] <= c {
				continue
			}
			// First sample whose end offset passed c.
			h := hist[part]
			i := sort.Search(len(h), func(i int) bool { return h[i].end > c })
			if i == len(h) {
				continue
			}
			born := h[i].t
			if i > 0 {
				born = (h[i-1].t + h[i].t) / 2
			}
			if age := now - born; age > p.LagSeconds {
				p.LagSeconds = age
			}
		}
		if prev != nil && now > prevT {
			p.Produce = float64(lag.EndSum-prev.EndSum) / (now - prevT)
			p.Consume = float64(lag.CommitSum-prev.CommitSum) / (now - prevT)
		}
		prev, prevT = &lag, now
		if kc != nil {
			var d appsv1.Deployment
			if err := kc.Get(ctx, types.NamespacedName{Namespace: *namespace, Name: *deployment}, &d); err == nil {
				if d.Spec.Replicas != nil {
					p.Replicas = *d.Spec.Replicas
				}
				p.Ready = d.Status.ReadyReplicas
			}
		}
		_ = w.Write(p.Row())
		w.Flush()
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
