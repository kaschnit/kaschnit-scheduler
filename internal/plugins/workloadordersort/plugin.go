package workloadordersort

import (
	"context"

	"github.com/kaschnit/qsched/internal/podutil"
	"k8s.io/apimachinery/pkg/runtime"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

const PluginName = "WorkloadOrderSort"

type Plugin struct{}

var _ fwk.QueueSortPlugin = (*Plugin)(nil)

func New(_ context.Context, _ runtime.Object, _ fwk.Handle) (fwk.Plugin, error) {
	return &Plugin{}, nil
}

func (plugin *Plugin) Name() string {
	return PluginName
}

func (plugin *Plugin) Less(a, b fwk.QueuedEntityInfo) bool {
	// Sort by priority.
	if a.GetPriority() != b.GetPriority() {
		return a.GetPriority() > b.GetPriority()
	}

	// Break tie by workload-order.
	aOrder, aOrdered := workloadOrder(a)
	bOrder, bOrdered := workloadOrder(b)
	if aOrdered && !bOrdered {
		return true
	}
	if !aOrdered && bOrdered {
		return false
	}

	// Either both are ordered, or both are unordered (aOrdered == bOrdered).
	// So aOrdered==true means both are ordered.
	if aOrdered && aOrder != bOrder {
		return aOrder < bOrder
	}

	// Break remaining ties by scheduler queue time.
	return a.GetTimestamp().Before(b.GetTimestamp())
}

func workloadOrder(entity fwk.QueuedEntityInfo) (uint64, bool) {
	podInfo, ok := entity.(*framework.QueuedPodInfo)
	if !ok {
		return 0, false
	}

	order, present, err := podutil.GetWorkloadOrder(podInfo.Pod)
	return order, present && err == nil
}
