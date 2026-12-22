// Command demo-consumer is the workload the benchmark scales: a Kafka
// consumer-group member that can process at most RATE_PER_POD messages per
// second, like a service bound by a database or an API it calls.
//
// Environment: BROKERS, TOPIC, GROUP, RATE_PER_POD (default 5000),
// METRICS_ADDR (default :8080, serves /metrics and /healthz).
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	consumed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "demo_consumer_messages_total", Help: "Messages processed."})
	latency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "demo_consumer_end_to_end_seconds", Help: "Time from produce to processing.",
		Buckets: []float64{.05, .1, .25, .5, 1, 2, 5, 10, 20, 30, 60, 120}})
	assigned = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "demo_consumer_assigned_partitions", Help: "Partitions owned by this pod."})
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	brokers := strings.Split(env("BROKERS", "localhost:9092"), ",")
	topic, group := env("TOPIC", "orders"), env("GROUP", "orders-workers")
	rate, err := strconv.ParseFloat(env("RATE_PER_POD", "5000"), 64)
	if err != nil || rate <= 0 {
		log.Error("RATE_PER_POD must be a positive number")
		os.Exit(2)
	}
	prometheus.MustRegister(consumed, latency, assigned)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AutoCommitInterval(time.Second),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			assigned.Add(float64(len(m[topic])))
			log.Info("assigned", "partitions", m[topic])
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, c *kgo.Client, m map[string][]int32) {
			assigned.Sub(float64(len(m[topic])))
			_ = c.CommitUncommittedOffsets(ctx)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			assigned.Sub(float64(len(m[topic])))
		}),
	)
	if err != nil {
		log.Error("client", "err", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	srv := &http.Server{Addr: env("METRICS_ADDR", ":8080"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "err", err)
		}
	}()

	// Pace processing: after n messages at least n/rate seconds have passed.
	start, n := time.Now(), 0.0
	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, 500)
		fetches.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.Canceled) {
				log.Warn("fetch", "topic", t, "partition", p, "err", err)
			}
		})
		now := time.Now()
		fetches.EachRecord(func(r *kgo.Record) {
			latency.Observe(now.Sub(r.Timestamp).Seconds())
		})
		k := float64(fetches.NumRecords())
		if k == 0 {
			start, n = time.Now(), 0
			continue
		}
		n += k
		consumed.Add(k)
		if wait := time.Duration(n/rate*float64(time.Second)) - time.Since(start); wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
			}
		}
		if time.Since(start) > 10*time.Second { // keep the pacing window short
			start, n = time.Now(), 0
		}
	}

	// Leave the group cleanly so the partitions move at once.
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = cl.CommitUncommittedOffsets(sctx)
	cl.Close()
	_ = srv.Shutdown(sctx)
}
