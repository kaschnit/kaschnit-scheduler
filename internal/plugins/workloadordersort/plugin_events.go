package workloadordersort

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

var _ fwk.EnqueueExtensions = (*Plugin)(nil)

func (plugin *Plugin) EventsToRegister(_ context.Context) ([]fwk.ClusterEventWithHint, error) {
	if plugin.activator == nil {
		return nil, nil
	}
	return []fwk.ClusterEventWithHint{
		{
			Event: fwk.ClusterEvent{
				Resource:   fwk.AssignedPod,
				ActionType: fwk.Delete,
			},
			QueueingHintFn: func(_ klog.Logger, _ *corev1.Pod, _, _ any) (fwk.QueueingHint, error) {
				return fwk.Queue, nil
			},
		},
	}, nil
}
