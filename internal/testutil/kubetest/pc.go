package kubetest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func NewPC(name string, value int32, preempt bool) *schedulingv1.PriorityClass {
	var preemptionPolicy corev1.PreemptionPolicy
	if preempt {
		preemptionPolicy = corev1.PreemptLowerPriority
	} else {
		preemptionPolicy = corev1.PreemptNever
	}

	return &schedulingv1.PriorityClass{
		Name:             name,
		Value:            value,
		PreemptionPolicy: &preemptionPolicy,
	}
}

// CreatePriorityClasses creates the given PriorityClasses in the cluster.
func (h *Harness) CreatePriorityClasses(tb testing.TB, pcs ...*schedulingv1.PriorityClass) {
	tb.Helper()

	pcClient := h.k8sClient.SchedulingV1().PriorityClasses()
	for _, pc := range pcs {
		_, err := pcClient.Create(tb.Context(), pc, metav1.CreateOptions{})
		require.NoError(tb, err, "failed to create priority class %s", pc.Name)
	}
}

func (h *Harness) deleteAllPriorityClasses(ctx context.Context) error {
	return h.k8sClient.SchedulingV1().PriorityClasses().DeleteCollection(ctx,
		metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(0)),
			PropagationPolicy:  new(metav1.DeletePropagationBackground),
		},
		metav1.ListOptions{})
}
