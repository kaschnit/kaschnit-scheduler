package v1

import (
	"github.com/kaschnit/qsched/apis/scheduling"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// QueueFQRN is the fully-qualified resource name of [Queue].
	QueueFQRN = "queues." + Version + "." + scheduling.GroupName
)

var (
	QueueGVR = SchemeGroupVersion.WithResource("queues")
	QueueGVK = SchemeGroupVersion.WithKind("Queue")
)

// QuotaSpec defines the quota for a [Queue].
type QuotaSpec struct {
	// Max is the max quota for this queue.
	// +optional
	Max corev1.ResourceList `json:"max,omitempty"`
	// Guaranteed is the guaranteed quota for this queue.
	// The guaranteed quota is the share of quota in this queue which cannot be preempted.
	// A queue's guarantee can be no greater than its max.
	// +optional
	Guaranteed corev1.ResourceList `json:"guaranteed,omitempty"`
}

// PreemptionRule is a bi-directional preemption rule.
// It defines who is allowed to preempt who.
type PreemptionRule struct {
	// FromPods are the pods within this queue than can preempt the selected queues/pods.
	// If this is omitted, this queue cannot preempt any selected queues/pods.
	// An explicit empty selector indicates all pods in this queue can selected queues/pods.
	// +optional
	FromPods *metav1.LabelSelector `json:"fromPods,omitempty"`
	// ToPods are the pods within the selected queues that this queue can preempt.
	// If this is omitted, this queue cannot preempt any pods from the selected queues.
	// An explicit empty selector indicates this queue can preempt all pods in the selected queues.
	// +optional
	ToPods *metav1.LabelSelector `json:"toPods,omitempty"`
}

// PreemptionSpec defines the preemption configuration for a [Queue].
type PreemptionSpec struct {
	// Preempts defines the criteria for what pods this queue's pods can preempt.
	// +optional
	Preempts PreemptionRule `json:"preempts,omitempty"`
	// PreemptedBy defines the criteria for what pods can preempt this queue's pods.
	// +optional
	PreemptedBy PreemptionRule `json:"preemptedBy,omitempty"`
}

// QueueSpec is the [Queue]'s spec.
type QueueSpec struct {
	// Quota is the queue's quota settings.
	// +optional
	Quota QuotaSpec `json:"quota,omitempty"`
	// Preemption is the queues' preemption settings.
	// +optional
	Preemption PreemptionSpec `json:"preemption,omitempty"`
}

// QuotaStatus is the [Queue]'s current quota state.
type QuotaStatus struct {
	// EffectiveMax is the effective max resource for this queue.
	// This takes into account unset resources, cluster capacity, etc.
	// +optional
	EffectiveMax corev1.ResourceList `json:"effectiveMax,omitempty"`
	// EffectiveGuaranteed is the effective guaranteed resource for this queue.
	// This takes into account unset resources (0), max quota, cluster capacity, etc.
	// +optional
	EffectiveGuaranteed corev1.ResourceList `json:"effectiveGuaranteed,omitempty"`
	// Used is the used quota for this queue.
	// +optional
	Used corev1.ResourceList `json:"used,omitempty"`
}

// QueueStatus is the [Queue]'s status.
type QueueStatus struct {
	// Quota is the queue's quota status.
	// +optional
	Quota QuotaStatus `json:"quota,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="CPU Used",type="string",JSONPath=".status.quota.used.cpu"
// +kubebuilder:printcolumn:name="CPU Guaranteed",type="string",JSONPath=".status.quota.effectiveGuaranteed.cpu"
// +kubebuilder:printcolumn:name="CPU Max",type="string",JSONPath=".status.quota.effectiveMax.cpu"
// +kubebuilder:printcolumn:name="Mem Used",type="string",JSONPath=".status.quota.used.memory"
// +kubebuilder:printcolumn:name="Mem Guaranteed",type="string",JSONPath=".status.quota.effectiveGuaranteed.memory"
// +kubebuilder:printcolumn:name="Mem Max",type="string",JSONPath=".status.quota.effectiveMax.memory"
// +kubebuilder:printcolumn:name="Pods Used",type="string",JSONPath=".status.quota.used.pods",priority=1
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

type Queue struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the queue's specification.
	// +optional
	Spec QueueSpec `json:"spec,omitempty"`
	// Status is the queue's status.
	// +optional
	Status QueueStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

type QueueList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// Items are the queues in this list.
	Items []Queue `json:"items"`
}
