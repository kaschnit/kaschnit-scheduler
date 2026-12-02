package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	componentbaseconfigv1alpha1 "k8s.io/component-base/config/v1alpha1"
)

type PreemptionConfig struct {
	// MaxCandidateNodes is the maximum number of victim nodes to collect for preemption.
	// This can be used to reduce the node search space for the best node to preempt.
	// If not provided, the absolute number of preemption victim nodes to score is
	// not bounded.
	MaxCandidateNodes *int32 `json:"maxCandidateNodes,omitempty"`
}

type StatusControllerConfig struct {
	// LeaderElection configures leader election for the queue status controller.
	LeaderElection componentbaseconfigv1alpha1.LeaderElectionConfiguration `json:"leaderElection,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:skip

// QuotaAwarePreemptionArgs holds arguments used to configure QuotaAwarePreemption plugin.
type QuotaAwarePreemptionArgs struct {
	metav1.TypeMeta `json:",inline"`

	// Preemption is the preemption config.
	Preemption PreemptionConfig `json:"preemption,omitempty"`

	// StatusController configures the queue status controller.
	StatusController StatusControllerConfig `json:"statusController,omitempty"`
}

const (
	// DefaultStatusControllerLeaseName is the default Lease name for the queue status controller.
	DefaultStatusControllerLeaseName = "qsched-status"
	// DefaultStatusControllerLeaseNamespace is the default Lease namespace for the queue status controller.
	DefaultStatusControllerLeaseNamespace = "kube-system"
)

// SetDefaults_QuotaAwarePreemptionArgs sets default values on [QuotaAwarePreemptionArgs].
func SetDefaults_QuotaAwarePreemptionArgs(obj *QuotaAwarePreemptionArgs) {
	le := &obj.StatusController.LeaderElection
	componentbaseconfigv1alpha1.RecommendedDefaultLeaderElectionConfiguration(le)
	if le.ResourceName == "" {
		le.ResourceName = DefaultStatusControllerLeaseName
	}
	if le.ResourceNamespace == "" {
		le.ResourceNamespace = DefaultStatusControllerLeaseNamespace
	}
}
