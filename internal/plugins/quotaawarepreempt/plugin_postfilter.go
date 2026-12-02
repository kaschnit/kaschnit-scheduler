package quotaawarepreempt

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/preemption"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
)

var _ fwk.PostFilterPlugin = (*Plugin)(nil)

// PostFilter implements [framework.PostFilterPlugin].
func (plugin *Plugin) PostFilter(
	ctx context.Context,
	state fwk.CycleState,
	pod *corev1.Pod,
	m fwk.NodeToStatusReader,
) (*fwk.PostFilterResult, *fwk.Status) {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "PostFilter",
		"pod", klog.KObj(pod))
	logger.V(5).Info("Running PostFilter")

	defer metrics.PreemptionAttempts.Inc()

	evaluator := preemption.NewEvaluator(
		plugin.Name(),
		plugin.fh,
		&preemptor{
			logger:     plugin.logger,
			fh:         plugin.fh,
			cycleState: state,
			cfg:        plugin.args.Preemption,
		},
		plugin.preemptExecutor,
	)

	result, status := evaluator.Preempt(ctx, state, pod, m)
	logger.Info("Got preemption result for pod",
		"result", result,
		"status", status)

	return result, status
}
