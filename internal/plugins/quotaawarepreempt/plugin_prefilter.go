package quotaawarepreempt

import (
	"context"
	"fmt"

	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

var (
	_ fwk.PreFilterPlugin     = (*Plugin)(nil)
	_ fwk.PreFilterExtensions = (*Plugin)(nil)
)

// PreFilter implements [framework.PreFilterPlugin].
func (plugin *Plugin) PreFilter(
	ctx context.Context,
	state fwk.CycleState,
	pod *corev1.Pod,
	nodes []fwk.NodeInfo,
) (*fwk.PreFilterResult, *fwk.Status) {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "PreFilter",
		"pod", klog.KObj(pod))
	logger.V(5).Info("Running PreFilter")

	queueName := podutil.GetQueueName(pod)
	if queueName == "" {
		// Still write an empty snapshot so PostFilter (vanilla preemption) can read CycleState.
		writeQueueSnapshot(state, newQueueSnapshotState(nil))
		return nil, fwk.NewStatus(fwk.Success)
	}

	requestedRes := alloc.PodRequest(pod)
	qSnapshot := newQueueSnapshotState(plugin.queueMgr)
	// Defer because below code may modify the snapshot's queueMgr.
	// Ensure we wait to write the state until we have made all modifications.
	defer writeQueueSnapshot(state, qSnapshot)

	podQ := qSnapshot.QueueMgr.GetByName(queueName)
	if podQ == nil {
		logger.Info("Pod references non-existent queue", "queue", queueName)
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable,
			fmt.Sprintf("Not eligible for scheduling because queue %q does not exist", queueName))
	}

	nodeList, err := plugin.fh.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return nil, fwk.NewStatus(fwk.Error, fmt.Sprintf("Error getting the node list: %v", err))
	}

	// Count pods with a nominated node against the quota, since they have effectively reserved some
	// space on a target node. Only count pods that are subject to the same quota and are same or
	// higher priority, since these are effectively "ahead" of the current pod behing evaluated.
	for _, node := range nodeList {
		nominatedPods := plugin.fh.NominatedPodsForNode(node.Node().Name)
		for _, nomPodInfo := range nominatedPods {
			if nomPodInfo.GetPod().GetUID() == pod.GetUID() {
				// Don't count this pod to avoid double-counting.
				continue
			}
			if corev1helpers.PodPriority(nomPodInfo.GetPod()) < corev1helpers.PodPriority(pod) {
				// Lower priority, don't count against quota.
				continue
			}

			nomQ := qSnapshot.QueueMgr.Get(nomPodInfo.GetPod())
			if nomQ == nil || nomQ.Name() != podQ.Name() {
				// Not assigned to a queue (meaning it's not subject to any quota) or it's
				// not assigned to the same queue. In either case, it's not subject to the
				// same quota as pod.
				continue
			}

			// Count towards the quota.
			podQ.Quota().AddPodIfNotPresent(nomPodInfo.GetPod())
		}
	}

	// If the pod has a nominated node for preemption, we must re-compute the quota for this
	// pod's queue to ensure that quota snapshot is in sync with the state of the cycle snapshot.
	// Quota is normally updated async by informer, so may be inconsistent.
	//
	// If we don't recompute this, we may return Unschedulable even if the preemptor's victim
	// has already terminated. This will lead to preemption possibly running again, since the
	// scheduler skips Filter and goes straight to PostFilter if PreFilter fails. In the preemption
	// logic of PostFilter, we perform preemption again if the nominated node appears "stale" (has
	// no terminating victims).
	logger = logger.WithValues(
		"used", podQ.Quota().Used(),
		"max", podQ.Quota().Max(),
		"requestedRes", requestedRes)
	if podQ.Quota().WouldPutOverMax(requestedRes) {
		logger.Info("Pod does not fit in quota")

		return nil, fwk.NewStatus(fwk.Unschedulable,
			fmt.Sprintf("Not eligible for scheduling because queue %s exceeds quota (quota=%s, requested=%s)",
				podQ.Name(), podQ.Quota(), requestedRes))
	}

	return nil, fwk.NewStatus(fwk.Success, "")
}

// PreFilterExtensions implements [framework.PreFilterPlugin].
func (plugin *Plugin) PreFilterExtensions() fwk.PreFilterExtensions {
	return plugin
}

// AddPod implements [framework.PreFilterExtensions].
func (plugin *Plugin) AddPod(
	ctx context.Context,
	state fwk.CycleState,
	podToSchedule *corev1.Pod,
	podInfoToAdd fwk.PodInfo,
	nodeInfo fwk.NodeInfo,
) *fwk.Status {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "AddPod",
		"podToSchedule", klog.KObj(podToSchedule),
		"podToAdd", klog.KObj(podInfoToAdd.GetPod()))
	logger.V(5).Info("Running AddPod")

	quotaSnapshot, err := readQueueSnapshot(state)
	if err != nil {
		logger.Error(err, "Failed to read quotaSnapshotState from cycleState")
		return fwk.NewStatus(fwk.Error, err.Error())
	}

	if err := quotaSnapshot.QueueMgr.AddPodIfNotPresent(podInfoToAdd.GetPod()); err != nil {
		logger.Error(err, "Failed to add Pod to its associated quota usage")
	}

	return fwk.NewStatus(fwk.Success, "")
}

// RemovePod implements [framework.PreFilterExtensions].
func (plugin *Plugin) RemovePod(
	ctx context.Context,
	state fwk.CycleState,
	podToSchedule *corev1.Pod,
	podInfoToRemove fwk.PodInfo,
	nodeInfo fwk.NodeInfo,
) *fwk.Status {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "RemovePod",
		"podToSchedule", klog.KObj(podToSchedule),
		"podToRemove", klog.KObj(podInfoToRemove.GetPod()))
	logger.V(5).Info("Running RemovePod")

	quotaSnapshot, err := readQueueSnapshot(state)
	if err != nil {
		logger.Error(err, "Failed to read quotaSnapshotState from cycleState")
		return fwk.NewStatus(fwk.Error, err.Error())
	}

	if err := quotaSnapshot.QueueMgr.DeletePodIfPresent(podInfoToRemove.GetPod()); err != nil {
		logger.Error(err, "Failed to delete Pod from its associated quota usage")
	}

	return fwk.NewStatus(fwk.Success, "")
}
