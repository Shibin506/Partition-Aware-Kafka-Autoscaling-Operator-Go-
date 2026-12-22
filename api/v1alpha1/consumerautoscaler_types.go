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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ScaleTargetRef names the workload whose replica count is managed.
type ScaleTargetRef struct {
	// Kind of the target. Deployment and StatefulSet are supported.
	// +kubebuilder:validation:Enum=Deployment;StatefulSet
	// +kubebuilder:default=Deployment
	Kind string `json:"kind,omitempty"`
	// Name of the target in the autoscaler's namespace.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// KafkaSource says where to read consumer lag from.
type KafkaSource struct {
	// Bootstrap servers, e.g. ["my-cluster-kafka-bootstrap.kafka:9092"].
	// +kubebuilder:validation:MinItems=1
	BootstrapServers []string `json:"bootstrapServers"`
	// Topic the consumer group reads.
	// +kubebuilder:validation:MinLength=1
	Topic string `json:"topic"`
	// Consumer group whose lag drives scaling.
	// +kubebuilder:validation:MinLength=1
	ConsumerGroup string `json:"consumerGroup"`
}

// ScalingPolicy tunes how replicas follow lag.
type ScalingPolicy struct {
	// Lag the group should be able to drain within, in seconds, on top of
	// keeping up with the incoming rate. Lower means more replicas.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=5
	TargetLagSeconds int32 `json:"targetLagSeconds,omitempty"`

	// Messages per second one replica can process. When unset the operator
	// learns it from what the consumers achieve while they are behind.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MessagesPerSecondPerReplica *int64 `json:"messagesPerSecondPerReplica,omitempty"`

	// Fallback while the per-replica rate is unknown: one replica per this
	// many messages of lag (the classic lag-threshold rule).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1000
	LagPerReplica int64 `json:"lagPerReplica,omitempty"`

	// Percentage of the per-replica rate to plan for; the rest is headroom
	// for rebalance pauses and noise.
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=100
	// +kubebuilder:default=70
	TargetUtilizationPercent int32 `json:"targetUtilizationPercent,omitempty"`

	// Minimum time between two scale-ups. Lag grows faster than pods start,
	// so the default does not delay scale-ups at all.
	// +kubebuilder:default="0s"
	ScaleUpCooldown *metav1.Duration `json:"scaleUpCooldown,omitempty"`

	// Scale down only to the highest recommendation seen in this window, and
	// no sooner than this long after the last scaling event.
	// +kubebuilder:default="120s"
	ScaleDownStabilization *metav1.Duration `json:"scaleDownStabilization,omitempty"`

	// Most replicas removed in one scale-down. 0 means no limit.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=0
	MaxScaleDownStep int32 `json:"maxScaleDownStep,omitempty"`

	// Round replica counts down to the smallest count that gives each
	// consumer the same number of partitions (12 partitions: 5 consumers
	// still leaves some with 3, so use 4).
	// +kubebuilder:default=true
	PartitionEfficientReplicas *bool `json:"partitionEfficientReplicas,omitempty"`
}

// ConsumerAutoscalerSpec defines the desired state of ConsumerAutoscaler.
type ConsumerAutoscalerSpec struct {
	ScaleTargetRef ScaleTargetRef `json:"scaleTargetRef"`
	Kafka          KafkaSource    `json:"kafka"`

	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=1
	MinReplicas int32 `json:"minReplicas,omitempty"`
	// Upper bound. The topic's partition count is always a second upper
	// bound: a consumer past it would sit idle.
	// +kubebuilder:validation:Minimum=1
	MaxReplicas int32 `json:"maxReplicas"`

	// How often lag is read.
	// +kubebuilder:default="5s"
	PollInterval *metav1.Duration `json:"pollInterval,omitempty"`

	// +optional
	Policy ScalingPolicy `json:"policy,omitempty"`
}

// Recommendation is one past desired-replica computation, kept for the
// scale-down stabilization window.
type Recommendation struct {
	Time     metav1.Time `json:"time"`
	Replicas int32       `json:"replicas"`
}

// ConsumerAutoscalerStatus defines the observed state of ConsumerAutoscaler.
type ConsumerAutoscalerStatus struct {
	// +optional
	Partitions int32 `json:"partitions,omitempty"`
	// +optional
	CurrentReplicas int32 `json:"currentReplicas,omitempty"`
	// +optional
	DesiredReplicas int32 `json:"desiredReplicas,omitempty"`
	// Total lag of the group on the topic, in messages.
	// +optional
	TotalLag int64 `json:"totalLag,omitempty"`
	// Lag divided by the consume rate: roughly how far behind the group is.
	// +optional
	LagSeconds string `json:"lagSeconds,omitempty"`
	// Incoming messages per second, from log-end offsets.
	// +optional
	ProduceRate string `json:"produceRate,omitempty"`
	// Messages per second the group commits.
	// +optional
	ConsumeRate string `json:"consumeRate,omitempty"`
	// Messages per second per replica used for the last decision.
	// +optional
	PerReplicaRate string `json:"perReplicaRate,omitempty"`
	// Learned per-replica rate from saturated samples, in milli-messages
	// per second (integers keep the API free of floats).
	// +optional
	LearnedRateMilli int64 `json:"learnedRateMilli,omitempty"`
	// Largest per-replica rate seen while the group kept up, in
	// milli-messages per second: a lower bound until a saturated sample.
	// +optional
	RateLowerBoundMilli int64 `json:"rateLowerBoundMilli,omitempty"`
	// Why the last decision was made.
	// +optional
	Reason string `json:"reason,omitempty"`

	// +optional
	LastScaleTime *metav1.Time `json:"lastScaleTime,omitempty"`
	// +optional
	LastSample *OffsetSample `json:"lastSample,omitempty"`
	// +optional
	Recommendations []Recommendation `json:"recommendations,omitempty"`

	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// OffsetSample is the previous offset reading, used to turn offsets into rates.
type OffsetSample struct {
	Time      metav1.Time `json:"time"`
	EndSum    int64       `json:"endSum"`
	CommitSum int64       `json:"commitSum"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=cas
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=`.spec.scaleTargetRef.name`
// +kubebuilder:printcolumn:name="Partitions",type=integer,JSONPath=`.status.partitions`
// +kubebuilder:printcolumn:name="Current",type=integer,JSONPath=`.status.currentReplicas`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.status.desiredReplicas`
// +kubebuilder:printcolumn:name="Lag",type=integer,JSONPath=`.status.totalLag`
// +kubebuilder:printcolumn:name="Lag-s",type=string,JSONPath=`.status.lagSeconds`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.reason`,priority=1

// ConsumerAutoscaler scales a Kafka consumer Deployment on lag, capped at
// the topic's partition count, with cooldowns.
type ConsumerAutoscaler struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ConsumerAutoscalerSpec   `json:"spec"`
	Status ConsumerAutoscalerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ConsumerAutoscalerList contains a list of ConsumerAutoscaler.
type ConsumerAutoscalerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ConsumerAutoscaler `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ConsumerAutoscaler{}, &ConsumerAutoscalerList{})
}
