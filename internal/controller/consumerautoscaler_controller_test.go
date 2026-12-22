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
	"errors"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	autoscalingv1alpha1 "github.com/Shibin506/kafka-lag-autoscaler/api/v1alpha1"
	"github.com/Shibin506/kafka-lag-autoscaler/internal/kafka"
)

// fakeLag returns whatever the test last set.
type fakeLag struct {
	mu  sync.Mutex
	lag kafka.Lag
	err error
}

// set reports a 6-partition topic with these offset sums.
func (f *fakeLag) set(endSum, commitSum int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lag = kafka.Lag{Partitions: 6, EndSum: endSum, CommitSum: commitSum, Total: endSum - commitSum}
	f.err = nil
}

func (f *fakeLag) Lag(context.Context, []string, string, string) (kafka.Lag, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lag, f.err
}

var _ = Describe("ConsumerAutoscaler controller", func() {
	ctx := context.Background()
	var (
		ns          string
		lag         *fakeLag
		now         time.Time
		rec         *record.FakeRecorder
		r           *ConsumerAutoscalerReconciler
		casKey      types.NamespacedName
		deplKey     types.NamespacedName
		t0          = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		reconcileAt = func(sec int) reconcile.Result {
			now = t0.Add(time.Duration(sec) * time.Second)
			res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: casKey})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		replicas = func() int32 {
			var d appsv1.Deployment
			Expect(k8sClient.Get(ctx, deplKey, &d)).To(Succeed())
			return *d.Spec.Replicas
		}
		// envtest runs no Deployment controller: mark pods ready by hand.
		markReady = func() {
			var d appsv1.Deployment
			Expect(k8sClient.Get(ctx, deplKey, &d)).To(Succeed())
			d.Status.Replicas = *d.Spec.Replicas
			d.Status.ReadyReplicas = *d.Spec.Replicas
			Expect(k8sClient.Status().Update(ctx, &d)).To(Succeed())
		}
		status = func() autoscalingv1alpha1.ConsumerAutoscalerStatus {
			var c autoscalingv1alpha1.ConsumerAutoscaler
			Expect(k8sClient.Get(ctx, casKey, &c)).To(Succeed())
			return c.Status
		}
	)

	BeforeEach(func() {
		n := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "cas-"}}
		Expect(k8sClient.Create(ctx, n)).To(Succeed())
		ns = n.Name
		lag = &fakeLag{}
		rec = record.NewFakeRecorder(100)
		r = &ConsumerAutoscalerReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Lag: lag,
			Recorder: rec, Now: func() time.Time { return now }}
		deplKey = types.NamespacedName{Namespace: ns, Name: "consumer"}
		casKey = types.NamespacedName{Namespace: ns, Name: "consumer"}

		labels := map[string]string{"app": "consumer"}
		Expect(k8sClient.Create(ctx, &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "consumer"},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To[int32](1),
				Selector: &metav1.LabelSelector{MatchLabels: labels},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: labels},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "consumer"}}},
				},
			},
		})).To(Succeed())
		markReady()

		Expect(k8sClient.Create(ctx, &autoscalingv1alpha1.ConsumerAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "consumer"},
			Spec: autoscalingv1alpha1.ConsumerAutoscalerSpec{
				ScaleTargetRef: autoscalingv1alpha1.ScaleTargetRef{Name: "consumer"},
				Kafka: autoscalingv1alpha1.KafkaSource{BootstrapServers: []string{"kafka:9092"},
					Topic: "orders", ConsumerGroup: "orders-workers"},
				MaxReplicas: 20,
				Policy: autoscalingv1alpha1.ScalingPolicy{
					MessagesPerSecondPerReplica: ptr.To[int64](100),
					ScaleDownStabilization:      &metav1.Duration{Duration: 60 * time.Second},
				},
			},
		})).To(Succeed())
	})

	It("applies the API defaults", func() {
		var c autoscalingv1alpha1.ConsumerAutoscaler
		Expect(k8sClient.Get(ctx, casKey, &c)).To(Succeed())
		Expect(c.Spec.ScaleTargetRef.Kind).To(Equal("Deployment"))
		Expect(c.Spec.MinReplicas).To(Equal(int32(1)))
		Expect(c.Spec.PollInterval.Duration).To(Equal(5 * time.Second))
		Expect(c.Spec.Policy.ScaleUpCooldown.Duration).To(BeZero())
		Expect(c.Spec.Policy.TargetLagSeconds).To(Equal(int32(5)))
		Expect(c.Spec.Policy.TargetUtilizationPercent).To(Equal(int32(70)))
		Expect(*c.Spec.Policy.PartitionEfficientReplicas).To(BeTrue())
	})

	It("scales up on lag, caps at partitions, and waits out the window before scaling down", func() {
		// First poll: nothing to do, requeue after the poll interval.
		lag.set(0, 0)
		res := reconcileAt(0)
		Expect(res.RequeueAfter).To(Equal(5 * time.Second))
		Expect(replicas()).To(Equal(int32(1)))
		Expect(status().Partitions).To(Equal(int32(6)))

		// 600 msg/s in, 100 out, 2500 behind: needs 1571 msg/s at 70%,
		// far more than 6 partitions allow. Capped at 6, not 20.
		lag.set(3000, 500)
		reconcileAt(5)
		Expect(replicas()).To(Equal(int32(6)))
		st := status()
		Expect(st.DesiredReplicas).To(Equal(int32(6)))
		Expect(st.TotalLag).To(Equal(int64(2500)))
		Expect(st.ProduceRate).To(Equal("600"))
		Expect(st.ConsumeRate).To(Equal("100"))
		Expect(st.Reason).To(ContainSubstring("capped at 6"))
		Expect(rec.Events).To(Receive(ContainSubstring("1 -> 6")))
		markReady()

		// Caught up, 100 msg/s: 2 replicas would do, but the window holds 6.
		lag.set(3500, 3500)
		reconcileAt(10)
		lag.set(6500, 6500)
		reconcileAt(40)
		Expect(replicas()).To(Equal(int32(6)))
		st = status()
		Expect(meta.FindStatusCondition(st.Conditions, ConditionAbleToScale).Reason).To(Equal("Stabilizing"))

		// 60 s after the burst's recommendation: down to 2.
		lag.set(10000, 10000)
		reconcileAt(75)
		Expect(replicas()).To(Equal(int32(2)))
		Expect(rec.Events).To(Receive(ContainSubstring("6 -> 2")))
		Expect(meta.IsStatusConditionTrue(status().Conditions, ConditionReady)).To(BeTrue())
	})

	It("reports Kafka errors without scaling", func() {
		lag.mu.Lock()
		lag.err = errors.New("dial tcp: connection refused")
		lag.mu.Unlock()
		res := reconcileAt(0)
		Expect(res.RequeueAfter).To(Equal(5 * time.Second))
		Expect(replicas()).To(Equal(int32(1)))
		c := meta.FindStatusCondition(status().Conditions, ConditionReady)
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal("KafkaError"))
	})

	It("reports a missing target", func() {
		Expect(k8sClient.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "consumer"}})).To(Succeed())
		lag.set(0, 0)
		reconcileAt(0)
		c := meta.FindStatusCondition(status().Conditions, ConditionReady)
		Expect(c.Reason).To(Equal("TargetNotFound"))
	})

	It("forgets rates when offsets go backwards (topic recreated)", func() {
		lag.set(5000, 5000)
		reconcileAt(0)
		lag.set(10, 0)
		reconcileAt(5)
		Expect(status().ProduceRate).To(BeEmpty())
	})
})
