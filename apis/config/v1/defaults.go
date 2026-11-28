package v1

import (
	componentbaseconfigv1alpha1 "k8s.io/component-base/config/v1alpha1"
)

const (
	// DefaultStatusControllerLeaseName is the default Lease name for the queue status controller.
	DefaultStatusControllerLeaseName = "kaschnit-scheduler-status"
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
