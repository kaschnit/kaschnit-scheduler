package kubetest

import (
	"context"
	"testing"

	schedulingv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CreateQueues creates the given Queue resources in the cluster.
func (h *Harness) CreateQueues(t *testing.T, queues ...*schedulingv1.Queue) {
	t.Helper()

	qClient := h.schedulingClient.SchedulingV1().Queues()
	for _, q := range queues {
		_, err := qClient.Create(t.Context(), q, metav1.CreateOptions{})
		require.NoError(t, err, "failed to create queue %s", q.Name)
	}
}

// GetQueue fetches a Queue resource by name.
func (h *Harness) GetQueue(ctx context.Context, name string) (*schedulingv1.Queue, error) {
	return h.schedulingClient.SchedulingV1().Queues().Get(ctx, name, metav1.GetOptions{})
}

// UpdateQueue updates a Queue resource.
func (h *Harness) UpdateQueue(t *testing.T, q *schedulingv1.Queue) *schedulingv1.Queue {
	t.Helper()

	updated, err := h.schedulingClient.SchedulingV1().Queues().Update(t.Context(), q, metav1.UpdateOptions{})
	require.NoError(t, err, "failed to update queue %s", q.Name)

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
