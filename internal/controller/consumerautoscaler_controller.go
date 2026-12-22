/*
Copyright 2026 Shibin Biji Thomas.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	autoscalingv1alpha1 "github.com/Shibin506/kafka-lag-autoscaler/api/v1alpha1"
	"github.com/Shibin506/kafka-lag-autoscaler/internal/kafka"
	"github.com/Shibin506/kafka-lag-autoscaler/internal/scaler"
)

// Condition types.
const (
	// ConditionReady: lag was read and the target found on the last poll.
	ConditionReady = "Ready"
	// ConditionAbleToScale: the last decision could be applied now (false
	// while a cooldown or stabilization window holds it back).
	ConditionAbleToScale = "AbleToScale"
)

// ConsumerAutoscalerReconciler reconciles a ConsumerAutoscaler object.
type ConsumerAutoscalerReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Lag      kafka.Reader
	Recorder record.EventRecorder
	// Now is the clock; nil means time.Now. Tests replace it.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=autoscaling.shibin.dev,resources=consumerautoscalers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=autoscaling.shibin.dev,resources=consumerautoscalers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=autoscaling.shibin.dev,resources=consumerautoscalers/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments;statefulsets,verbs=get;list;watch;patch;update
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile reads the group's lag, decides a replica count and applies it.
// It runs once per poll interval for each ConsumerAutoscaler.
func (r *ConsumerAutoscalerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}

	var cas autoscalingv1alpha1.ConsumerAutoscaler
	if err := r.Get(ctx, req.NamespacedName, &cas); err != nil {
		if apierrors.IsNotFound(err) {
			forgetMetrics(req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	poll := durationOr(cas.Spec.PollInterval, 5*time.Second)
	if poll <= 0 {
		poll = 5 * time.Second
	}
	requeue := ctrl.Result{RequeueAfter: poll}

	// The workload being scaled.
	current, ready, target, err := r.readTarget(ctx, &cas)
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.notReady(ctx, &cas, "TargetNotFound", fmt.Sprintf("%s %s not found", cas.Spec.ScaleTargetRef.Kind, cas.Spec.ScaleTargetRef.Name))
			return requeue, nil
		}
		return ctrl.Result{}, err
	}

	// Lag.
	k := cas.Spec.Kafka
	lag, err := r.Lag.Lag(ctx, k.BootstrapServers, k.Topic, k.ConsumerGroup)
	if err != nil {
		log.Info("reading lag failed", "error", err.Error())
		lagReadErrors.WithLabelValues(cas.Namespace, cas.Name).Inc()
		r.notReady(ctx, &cas, "KafkaError", err.Error())
		return requeue, nil
	}

	obs := scaler.Observation{
		Now:        now,
		Partitions: lag.Partitions,
		Current:    current,
		Ready:      ready,
		Lag:        lag.Total,
	}
	if s := cas.Status.LastSample; s != nil {
		dt := now.Sub(s.Time.Time).Seconds()
		// Rates need two samples close together, from the same topic
		// (offsets never go backwards unless it was recreated).
		if dt > 0 && dt <= 10*poll.Seconds() && lag.EndSum >= s.EndSum && lag.CommitSum >= s.CommitSum {
			obs.ProduceRate = float64(lag.EndSum-s.EndSum) / dt
			obs.ConsumeRate = float64(lag.CommitSum-s.CommitSum) / dt
			obs.RatesKnown = true
		}
	}

	policy := policyFrom(&cas)
	state := stateFrom(&cas.Status)
	d, state := scaler.Decide(policy, obs, state)

	if d.Replicas != current {
		if err := r.scale(ctx, target, d.Replicas); err != nil {
			return ctrl.Result{}, fmt.Errorf("scaling %s: %w", cas.Spec.ScaleTargetRef.Name, err)
		}
		log.Info("scaled", "target", cas.Spec.ScaleTargetRef.Name, "from", current, "to", d.Replicas, "reason", d.Reason)
		if r.Recorder != nil {
			r.Recorder.Eventf(&cas, corev1.EventTypeNormal, "Scaled", "%d -> %d: %s", current, d.Replicas, d.Reason)
		}
		scaleEvents.WithLabelValues(cas.Namespace, cas.Name, direction(current, d.Replicas)).Inc()
	}

	// Status.
	st := &cas.Status
	st.Partitions = lag.Partitions
	st.CurrentReplicas = current
	st.DesiredReplicas = d.Replicas
	st.TotalLag = lag.Total
	st.LagSeconds = formatRate(d.LagSeconds, 1)
	st.ProduceRate, st.ConsumeRate = "", ""
	if obs.RatesKnown {
		st.ProduceRate = formatRate(obs.ProduceRate, 0)
		st.ConsumeRate = formatRate(obs.ConsumeRate, 0)
	}
	st.PerReplicaRate = ""
	if d.PerReplicaRate > 0 {
		st.PerReplicaRate = formatRate(d.PerReplicaRate, 0)
	}
	st.Reason = d.Reason
	st.LearnedRateMilli = int64(math.Round(state.LearnedRate * 1000))
	st.RateLowerBoundMilli = int64(math.Round(state.RateLowerBound * 1000))
	if !state.LastScale.IsZero() {
		t := metav1.NewTime(state.LastScale)
		st.LastScaleTime = &t
	}
	st.Recommendations = st.Recommendations[:0]
	for _, rec := range state.Recommendations {
		st.Recommendations = append(st.Recommendations,
			autoscalingv1alpha1.Recommendation{Time: metav1.NewTime(rec.Time), Replicas: rec.Replicas})
	}
	st.LastSample = &autoscalingv1alpha1.OffsetSample{Time: metav1.NewTime(now), EndSum: lag.EndSum, CommitSum: lag.CommitSum}
	meta.SetStatusCondition(&st.Conditions, metav1.Condition{
		Type: ConditionReady, Status: metav1.ConditionTrue, Reason: "LagRead",
		Message: fmt.Sprintf("%d partitions, lag %d", lag.Partitions, lag.Total), ObservedGeneration: cas.Generation,
	})
	able := metav1.Condition{Type: ConditionAbleToScale, Status: metav1.ConditionTrue, Reason: "ReadyForNewScale",
		Message: d.Reason, ObservedGeneration: cas.Generation}
	if d.Replicas != d.Recommended && d.Replicas == current {
		able.Status, able.Reason = metav1.ConditionFalse, "Stabilizing"
	}
	meta.SetStatusCondition(&st.Conditions, able)
	if err := r.Status().Update(ctx, &cas); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{Requeue: true}, nil
		}
		return ctrl.Result{}, err
	}

	recordMetrics(&cas, obs, d)
	return requeue, nil
}

// readTarget returns the target's desired and ready replicas.
func (r *ConsumerAutoscalerReconciler) readTarget(ctx context.Context, cas *autoscalingv1alpha1.ConsumerAutoscaler) (int32, int32, client.Object, error) {
	key := types.NamespacedName{Namespace: cas.Namespace, Name: cas.Spec.ScaleTargetRef.Name}
	switch cas.Spec.ScaleTargetRef.Kind {
	case "StatefulSet":
		var s appsv1.StatefulSet
		if err := r.Get(ctx, key, &s); err != nil {
			return 0, 0, nil, err
		}
		return replicasOf(s.Spec.Replicas), s.Status.ReadyReplicas, &s, nil
	default:
		var d appsv1.Deployment
		if err := r.Get(ctx, key, &d); err != nil {
			return 0, 0, nil, err
		}
		return replicasOf(d.Spec.Replicas), d.Status.ReadyReplicas, &d, nil
	}
}

func (r *ConsumerAutoscalerReconciler) scale(ctx context.Context, obj client.Object, replicas int32) error {
	patch := client.RawPatch(types.MergePatchType, []byte(fmt.Sprintf(`{"spec":{"replicas":%d}}`, replicas)))
	return r.Patch(ctx, obj, patch)
}

func (r *ConsumerAutoscalerReconciler) notReady(ctx context.Context, cas *autoscalingv1alpha1.ConsumerAutoscaler, reason, msg string) {
	meta.SetStatusCondition(&cas.Status.Conditions, metav1.Condition{
		Type: ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: msg, ObservedGeneration: cas.Generation,
	})
	if r.Recorder != nil {
		r.Recorder.Event(cas, corev1.EventTypeWarning, reason, msg)
	}
	if err := r.Status().Update(ctx, cas); err != nil && !apierrors.IsConflict(err) {
		logf.FromContext(ctx).Error(err, "updating status")
	}
}

func policyFrom(cas *autoscalingv1alpha1.ConsumerAutoscaler) scaler.Policy {
	sp := cas.Spec.Policy
	p := scaler.Policy{
		MinReplicas:            cas.Spec.MinReplicas,
		MaxReplicas:            cas.Spec.MaxReplicas,
		TargetLagSeconds:       float64(sp.TargetLagSeconds),
		TargetUtilization:      float64(sp.TargetUtilizationPercent) / 100,
		LagPerReplica:          sp.LagPerReplica,
		ScaleUpCooldown:        durationOr(sp.ScaleUpCooldown, 0),
		ScaleDownStabilization: durationOr(sp.ScaleDownStabilization, 120*time.Second),
		MaxScaleDownStep:       sp.MaxScaleDownStep,
		PartitionEfficient:     sp.PartitionEfficientReplicas == nil || *sp.PartitionEfficientReplicas,
	}
	if sp.MessagesPerSecondPerReplica != nil {
		p.PerReplicaRate = float64(*sp.MessagesPerSecondPerReplica)
	}
	if p.TargetLagSeconds <= 0 {
		p.TargetLagSeconds = 5
	}
	if p.TargetUtilization <= 0 {
		p.TargetUtilization = 0.7
	}
	if p.LagPerReplica <= 0 {
		p.LagPerReplica = 1000
	}
	return p
}

func stateFrom(st *autoscalingv1alpha1.ConsumerAutoscalerStatus) scaler.State {
	s := scaler.State{
		LearnedRate:    float64(st.LearnedRateMilli) / 1000,
		RateLowerBound: float64(st.RateLowerBoundMilli) / 1000,
	}
	if st.LastScaleTime != nil {
		s.LastScale = st.LastScaleTime.Time
	}
	for _, rec := range st.Recommendations {
		s.Recommendations = append(s.Recommendations, scaler.Recommendation{Time: rec.Time.Time, Replicas: rec.Replicas})
	}
	return s
}

func durationOr(d *metav1.Duration, def time.Duration) time.Duration {
	if d == nil {
		return def
	}
	return d.Duration
}

func replicasOf(p *int32) int32 {
	if p == nil {
		return 1
	}
	return *p
}

func direction(from, to int32) string {
	if to > from {
		return "up"
	}
	return "down"
}

func formatRate(v float64, prec int) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return ""
	}
	return strconv.FormatFloat(v, 'f', prec, 64)
}

// SetupWithManager sets up the controller with the Manager. Reconciles are
// driven by the poll interval (RequeueAfter); spec changes trigger one at
// once, status updates do not.
func (r *ConsumerAutoscalerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&autoscalingv1alpha1.ConsumerAutoscaler{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Named("consumerautoscaler").
		Complete(r)
}
