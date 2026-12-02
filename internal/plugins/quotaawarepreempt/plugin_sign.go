package quotaawarepreempt

import (
	"context"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
)

var _ fwk.SignPlugin = (*Plugin)(nil)

// QueueSignerName is the name of the [fwk.SignFragment] key for the pod's queue.
const QueueSignerName = "v1.Pod.Labels[" + scheduling.LabelKeyQueue + "]"

// SignPod implements [framework.SignPlugin].
func (plugin *Plugin) SignPod(_ context.Context, pod *corev1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	return []fwk.SignFragment{{
		Key:   QueueSignerName,
		Value: podutil.GetQueueName(pod),
	}}, nil
}
