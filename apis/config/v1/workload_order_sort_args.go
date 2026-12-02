package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PreFilterActivateConfig configures targeted activation of higher-precedence
// pending pods from the PreFilter extension point.
type PreFilterActivateConfig struct {
	// Enabled controls whether PreFilter yields and activates higher-precedence
	// pending pods. Defaults to true.
	Enabled *bool `json:"enabled,omitempty"`

	// MaxPodsToActivate caps the number of higher-precedence pending pods
	// activated per PreFilter yield. Must be positive. Defaults to 8.
	MaxPodsToActivate *int32 `json:"maxPodsToActivate,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:skip

// WorkloadOrderSortArgs holds arguments used to configure the WorkloadOrderSort plugin.
type WorkloadOrderSortArgs struct {
	metav1.TypeMeta `json:",inline"`

	// PreFilterActivate configures targeted activation in PreFilter.
	PreFilterActivate PreFilterActivateConfig `json:"preFilterActivate,omitempty"`
}

const (
	// DefaultPreFilterActivateEnabled is the default value for WorkloadOrderSortArgs.PreFilterActivate.Enabled.
	DefaultPreFilterActivateEnabled = true
	// DefaultMaxPodsToActivate is the default value for WorkloadOrderSortArgs.PreFilterActivate.MaxPodsToActivate.
	DefaultMaxPodsToActivate int32 = 8
)

// SetDefaults_WorkloadOrderSortArgs sets default values on [WorkloadOrderSortArgs].
func SetDefaults_WorkloadOrderSortArgs(obj *WorkloadOrderSortArgs) {
	if obj.PreFilterActivate.Enabled == nil {
		obj.PreFilterActivate.Enabled = new(DefaultPreFilterActivateEnabled)
	}
	if obj.PreFilterActivate.MaxPodsToActivate == nil {
		obj.PreFilterActivate.MaxPodsToActivate = new(DefaultMaxPodsToActivate)
	}
}
