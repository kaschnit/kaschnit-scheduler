package quotaawarepreempt

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

var _ fwk.PreEnqueuePlugin = (*Plugin)(nil)

// PreEnqueue implements [framework.PreEnqueuePlugin].
func (plugin *Plugin) PreEnqueue(ctx context.Context, pod *corev1.Pod) *fwk.Status {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "PreEnqueue",
		"pod", klog.KObj(pod))
	logger.V(5).Info("Running PreEnqueue")

	// When async preemption is not enabled, no need to gate pods that are preempting because
	// a sync preemption cycle doesn't complete until preemption completes.
	if !plugin.fts.EnableAsyncPreemption {
		return nil
	}

	// If the pod is running preemption, gate from enqueue so it doesn't run preemption again.
	if plugin.preemptExecutor.IsPodRunningPreemption(pod.GetUID()) {
		logger.Info("Pod is already preempting, gating until completed")
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "waiting for the preemption for this pod to be finished")
	}

	return nil
}
