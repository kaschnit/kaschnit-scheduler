package kubetest

import (
	"context"
	"testing"

	schedulingv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CreateQueues creates the given Queue resources in the cluster.
func (h *Harness) CreateQueues(tb testing.TB, queues ...*schedulingv1.Queue) {
	tb.Helper()

	qClient := h.schedulingClient.SchedulingV1().Queues()
	for _, q := range queues {
		_, err := qClient.Create(tb.Context(), q, metav1.CreateOptions{})
		require.NoError(tb, err, "failed to create queue %s", q.Name)
	}
}

// GetQueue fetches a Queue resource by name.
func (h *Harness) GetQueue(ctx context.Context, name string) (*schedulingv1.Queue, error) {
	return h.schedulingClient.SchedulingV1().Queues().Get(ctx, name, metav1.GetOptions{})
}

// UpdateQueue updates a Queue resource.
func (h *Harness) UpdateQueue(tb testing.TB, q *schedulingv1.Queue) *schedulingv1.Queue {
	tb.Helper()

	updated, err := h.schedulingClient.SchedulingV1().Queues().Update(tb.Context(), q, metav1.UpdateOptions{})
	require.NoError(tb, err, "failed to update queue %s", q.Name)

	return updated
}

func (h *Harness) deleteAllQueues(ctx context.Context) error {
	return h.schedulingClient.SchedulingV1().Queues().DeleteCollection(ctx,
		metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(0)),
			PropagationPolicy:  new(metav1.DeletePropagationBackground),
		},
		metav1.ListOptions{})
}
