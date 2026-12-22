package controller

import (
	"math"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	autoscalingv1alpha1 "github.com/Shibin506/kafka-lag-autoscaler/api/v1alpha1"
	"github.com/Shibin506/kafka-lag-autoscaler/internal/scaler"
)

var labels = []string{"namespace", "name"}

var (
	gLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_lag_messages", Help: "Total consumer-group lag on the topic."}, labels)
	gLagSeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_lag_seconds", Help: "Lag divided by the consume rate."}, labels)
	gProduce = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_produce_rate", Help: "Messages/s arriving on the topic."}, labels)
	gConsume = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_consume_rate", Help: "Messages/s committed by the group."}, labels)
	gPerReplica = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_per_replica_rate", Help: "Messages/s per replica used for decisions."}, labels)
	gPartitions = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_partitions", Help: "Partitions of the topic (the replica cap)."}, labels)
	gCurrent = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_current_replicas", Help: "Replicas of the target before the decision."}, labels)
	gDesired = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_desired_replicas", Help: "Replicas set by the decision."}, labels)
	gRecommended = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_autoscaler_recommended_replicas", Help: "Replicas the group needs, before cooldown and stabilization."}, labels)
	scaleEvents = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_autoscaler_scale_events_total", Help: "Scale operations by direction."}, append(labels, "direction"))
	lagReadErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_autoscaler_lag_read_errors_total", Help: "Failed lag reads."}, labels)
)

func init() {
	ctrlmetrics.Registry.MustRegister(gLag, gLagSeconds, gProduce, gConsume, gPerReplica, gPartitions,
		gCurrent, gDesired, gRecommended, scaleEvents, lagReadErrors)
}

func recordMetrics(cas *autoscalingv1alpha1.ConsumerAutoscaler, o scaler.Observation, d scaler.Decision) {
	l := []string{cas.Namespace, cas.Name}
	gLag.WithLabelValues(l...).Set(float64(o.Lag))
	if !math.IsNaN(d.LagSeconds) && !math.IsInf(d.LagSeconds, 0) {
		gLagSeconds.WithLabelValues(l...).Set(d.LagSeconds)
	}
	if o.RatesKnown {
		gProduce.WithLabelValues(l...).Set(o.ProduceRate)
		gConsume.WithLabelValues(l...).Set(o.ConsumeRate)
	}
	gPerReplica.WithLabelValues(l...).Set(d.PerReplicaRate)
	gPartitions.WithLabelValues(l...).Set(float64(o.Partitions))
	gCurrent.WithLabelValues(l...).Set(float64(o.Current))
	gDesired.WithLabelValues(l...).Set(float64(d.Replicas))
	gRecommended.WithLabelValues(l...).Set(float64(d.Recommended))
}

func forgetMetrics(namespace, name string) {
	for _, g := range []*prometheus.GaugeVec{gLag, gLagSeconds, gProduce, gConsume, gPerReplica, gPartitions, gCurrent, gDesired, gRecommended} {
		g.DeleteLabelValues(namespace, name)
	}
	lagReadErrors.DeleteLabelValues(namespace, name)
	scaleEvents.DeletePartialMatch(map[string]string{"namespace": namespace, "name": name})
}
