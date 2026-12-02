package workloadordersort

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

var _ fwk.PreFilterPlugin = (*Plugin)(nil)

// yieldPreFilterMessage is intentionally constant so kube-scheduler's updatePod
// skips redundant PatchPodStatus API calls on repeated yields.
const yieldPreFilterMessage = "yielding to higher-precedence pending pods"

func (plugin *Plugin) PreFilter(ctx context.Context, _ fwk.CycleState, pod *corev1.Pod, _ []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	if plugin.activator == nil {
		return nil, nil
	}
	return plugin.activator.preFilter(ctx, pod)
}

func (plugin *Plugin) PreFilterExtensions() fwk.PreFilterExtensions {
	return nil
}

// preFilterActivator prevents backoffQ ordering leakage by yielding in PreFilter
// whenever strictly higher-precedence pending pods have not yet been tried since
// the most recent resource release, activating them ahead of the yielding pod.
type preFilterActivator struct {
	handle            fwk.Handle
	profileName       string
	podLister         corelisters.PodLister
	maxPodsToActivate int

	// releaseEpoch starts at 1 and increments whenever an assigned pod completes
	// or is deleted. Any pod with lastActivatedEpoch[uid] < releaseEpoch is
	// eligible to be activated once in that epoch.
	releaseEpoch atomic.Uint64

	mu                 sync.Mutex
	lastActivatedEpoch map[types.UID]uint64
}

func newPreFilterActivator(handle fwk.Handle, maxPodsToActivate int) (*preFilterActivator, error) {
	podsInformer := handle.SharedInformerFactory().Core().V1().Pods()
	a := &preFilterActivator{
		handle:             handle,
		profileName:        handle.ProfileName(),
		podLister:          podsInformer.Lister(),
		maxPodsToActivate:  maxPodsToActivate,
		lastActivatedEpoch: make(map[types.UID]uint64),
	}
	a.releaseEpoch.Store(1)

	if _, err := podsInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: a.onPodUpdate,
		DeleteFunc: a.onPodDelete,
	}); err != nil {
		return nil, err
	}

	return a, nil
}

func (a *preFilterActivator) onPodUpdate(oldObj, newObj any) {
	oldPod, ok1 := oldObj.(*corev1.Pod)
	newPod, ok2 := newObj.(*corev1.Pod)
	if !ok1 || !ok2 {
		return
	}

	if oldPod.Spec.NodeName == "" && newPod.Spec.NodeName != "" {
		a.mu.Lock()
		delete(a.lastActivatedEpoch, newPod.UID)
		a.mu.Unlock()
	}

	if newPod.Spec.NodeName != "" && !isTerminalPhase(oldPod.Status.Phase) && isTerminalPhase(newPod.Status.Phase) {
		a.releaseEpoch.Add(1)
	}
}

func (a *preFilterActivator) onPodDelete(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			return
		}
		pod, ok = tombstone.Obj.(*corev1.Pod)
		if !ok || pod == nil {
			return
		}
	}

	a.mu.Lock()
	delete(a.lastActivatedEpoch, pod.UID)
	a.mu.Unlock()

	if pod.Spec.NodeName != "" {
		a.releaseEpoch.Add(1)
	}
}

func (a *preFilterActivator) preFilter(ctx context.Context, pod *corev1.Pod) (*fwk.PreFilterResult, *fwk.Status) {
	epoch := a.releaseEpoch.Load()

	pods, err := a.podLister.List(labels.Everything())
	if err != nil {
		return nil, nil
	}

	a.mu.Lock()
	var better []*corev1.Pod
	for _, cand := range pods {
		if !a.isEligibleCandidate(cand, pod) {
			continue
		}
		if a.lastActivatedEpoch[cand.UID] >= epoch {
			continue
		}
		better = append(better, cand)
	}
	if len(better) == 0 {
		a.lastActivatedEpoch[pod.UID] = epoch
		a.mu.Unlock()
		return nil, nil
	}

	slices.SortFunc(better, comparePendingPods)
	if len(better) > a.maxPodsToActivate {
		better = better[:a.maxPodsToActivate]
	}

	// Mark candidates at activation time so each pod can be activated at most once
	// per epoch, preventing loops even if another plugin blocks it before PreFilter.
	toActivate := make(map[string]*corev1.Pod, len(better)+1)
	for _, cand := range better {
		a.lastActivatedEpoch[cand.UID] = epoch
		toActivate[cand.Namespace+"/"+cand.Name] = cand
	}
	a.mu.Unlock()

	// Re-activate the yielding pod so it retries immediately after the activated pods
	// if they cannot fit.
	toActivate[pod.Namespace+"/"+pod.Name] = pod
	a.handle.Activate(klog.FromContext(ctx), toActivate)

	return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, yieldPreFilterMessage)
}

func (a *preFilterActivator) isEligibleCandidate(cand, current *corev1.Pod) bool {
	if cand.UID == current.UID ||
		cand.Spec.NodeName != "" ||
		cand.DeletionTimestamp != nil ||
		cand.Spec.SchedulerName != a.profileName ||
		len(cand.Spec.SchedulingGates) > 0 ||
		isTerminalPhase(cand.Status.Phase) {
		return false
	}
	return podPrecedes(cand, current)
}

func isTerminalPhase(phase corev1.PodPhase) bool {
	return phase == corev1.PodSucceeded || phase == corev1.PodFailed
}
