package workloadordersort

import (
	"cmp"

	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

var _ fwk.QueueSortPlugin = (*Plugin)(nil)

func (plugin *Plugin) Less(a, b fwk.QueuedEntityInfo) bool {
	aOrder, aOrdered := entityWorkloadOrder(a)
	bOrder, bOrdered := entityWorkloadOrder(b)
	if c := comparePrecedence(a.GetPriority(), aOrder, aOrdered, b.GetPriority(), bOrder, bOrdered); c != 0 {
		return c < 0
	}

	// Break remaining ties by scheduler queue time.
	return a.GetTimestamp().Before(b.GetTimestamp())
}

// comparePrecedence compares two scheduling entities by priority (higher first),
// then by valid workload-order (lower first, ordered before unordered).
// Returns -1 if a precedes b, +1 if b precedes a, and 0 if they have equal precedence.
func comparePrecedence(aPriority int32, aOrder uint64, aOrdered bool, bPriority int32, bOrder uint64, bOrdered bool) int {
	if aPriority != bPriority {
		if aPriority > bPriority {
			return -1
		}
		return 1
	}

	if aOrdered != bOrdered {
		if aOrdered {
			return -1
		}
		return 1
	}

	if aOrdered && aOrder != bOrder {
		if aOrder < bOrder {
			return -1
		}
		return 1
	}

	return 0
}

func entityWorkloadOrder(entity fwk.QueuedEntityInfo) (uint64, bool) {
	podInfo, ok := entity.(*framework.QueuedPodInfo)
	if !ok {
		return 0, false
	}
	return podWorkloadOrder(podInfo.Pod)
}

func podWorkloadOrder(pod *corev1.Pod) (uint64, bool) {
	order, present, err := podutil.GetWorkloadOrder(pod)
	return order, present && err == nil
}

func podPrecedes(a, b *corev1.Pod) bool {
	aOrder, aOrdered := podWorkloadOrder(a)
	bOrder, bOrdered := podWorkloadOrder(b)
	return comparePrecedence(corev1helpers.PodPriority(a), aOrder, aOrdered, corev1helpers.PodPriority(b), bOrder, bOrdered) < 0
}

func comparePendingPods(a, b *corev1.Pod) int {
	aOrder, aOrdered := podWorkloadOrder(a)
	bOrder, bOrdered := podWorkloadOrder(b)
	if c := comparePrecedence(corev1helpers.PodPriority(a), aOrder, aOrdered, corev1helpers.PodPriority(b), bOrder, bOrdered); c != 0 {
		return c
	}
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		if a.CreationTimestamp.Before(&b.CreationTimestamp) {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(a.Namespace, b.Namespace); c != 0 {
		return c
	}
	return cmp.Compare(a.Name, b.Name)
}
