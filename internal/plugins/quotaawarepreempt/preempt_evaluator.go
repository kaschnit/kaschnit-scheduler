package quotaawarepreempt

import (
	"slices"

	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/podutil"
	"github.com/kaschnit/qsched/internal/queue"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	fwk "k8s.io/kube-scheduler/framework"
)

type PreemptEvaluator interface {
	FindPotentialPreemptVictims(pods []fwk.PodInfo) []fwk.PodInfo
	CanPodPreemptOthers() bool
	CanPreemptPod(victim *corev1.Pod) bool
	WouldBeOverMaxQuota() bool
}

// NewPreemptEvaluator creates a new [PreemptEvaluator].
func NewPreemptEvaluator(queueMgr *queue.Manager, preemptor *corev1.Pod) PreemptEvaluator {
	if preemptor == nil {
		return noopPreemptEvaluator{}
	}

	podPrio := corev1helpers.PodPriority(preemptor)

	if queueName := podutil.GetQueueName(preemptor); queueName != "" {
		if queueMgr == nil {
			return noopPreemptEvaluator{}
		}

		q := queueMgr.GetByName(queueName)
		if q == nil {
			// Pod references a queue that does not exist; do not fall back to vanilla preemption.
			return noopPreemptEvaluator{}
		}

		return queuePreemptEvaluator{
			queueMgr:     queueMgr,
			pod:          preemptor,
			queue:        q,
			podPrio:      podPrio,
			requestedRes: alloc.PodRequest(preemptor),
		}
	}

	return vanillaPreemptEvaluator{
		pod:     preemptor,
		podPrio: podPrio,
	}
}

// queuePreemptEvaluator evaluates preemption for pods belonging to queues.
type queuePreemptEvaluator struct {
	queueMgr     *queue.Manager
	pod          *corev1.Pod
	queue        *queue.Queue
	podPrio      int32
	requestedRes alloc.Resources
}

func (qp queuePreemptEvaluator) FindPotentialPreemptVictims(pods []fwk.PodInfo) []fwk.PodInfo {
	if !qp.CanPodPreemptOthers() {
		return nil
	}

	// Sort in ascending priority order so we choose lower-priority victims first.
	// This ensures that stopping potential victim selection due to guarantee is done
	// before selecting the more-important pods.
	pods = slices.Clone(pods)
	slices.SortFunc(pods, func(a, b fwk.PodInfo) int {
		return podutil.CompareImportanceAsc(a.GetPod(), b.GetPod())
	})

	queueMgrSnapshot := qp.queueMgr.Clone()

	var potentialVictims []fwk.PodInfo
	for _, victimInfo := range pods {
		if qp.CanPreemptPod(victimInfo.GetPod()) {
			victimQ := queueMgrSnapshot.Get(victimInfo.GetPod())
			if victimQ.Name() == qp.queue.Name() {
				// Same queue, no over-guarantee check; guarantee does not gate
				// preemptability within the same queue.
				potentialVictims = append(potentialVictims, victimInfo)
			} else {
				// Different queue, ensure above guarantee before preempting.
				victimRes := alloc.PodRequest(victimInfo.GetPod())
				if victimQ.Quota().IsOverGuaranteeFor(victimRes) {
					_ = queueMgrSnapshot.DeletePodIfPresent(victimInfo.GetPod())
					potentialVictims = append(potentialVictims, victimInfo)
				}
			}
		}
	}

	return potentialVictims
}

// CanPodPreemptOthers returns whether the pod is allowed to preempt other pods.
// This is based only on the configuration of the pod and its queue, not other queues or pods.
func (qp queuePreemptEvaluator) CanPodPreemptOthers() bool {
	if !podutil.PolicyAllowsPreemption(qp.pod) {
		return false
	}

	preemptionCfg := qp.queue.PreemptionConfig()

	// Can q prempt at all?
	if !preemptionCfg.Preempts.CanPreempt() {
		return false
	}

	// Does q allow pod to preempt others at all?
	if !preemptionCfg.Preempts.FromPods.Matches(labels.Set(qp.pod.Labels)) {
		return false
	}

	return true
}

// CanPreemptPod returns whether preemptor can preempt victim.
func (qp queuePreemptEvaluator) CanPreemptPod(victim *corev1.Pod) bool {
	if victim == nil || qp.queue == nil || qp.queueMgr == nil {
		return false
	}

	if !qp.CanPodPreemptOthers() {
		return false
	}

	if corev1helpers.PodPriority(victim) >= qp.podPrio {
		// Not a victim if it's same or higher priority than the preemptor.
		// This is a hard requirement to prevent endless preemption loop.
		return false
	}

	// Check if preemptor matches victim (egress / preempts rules).
	// CanPreempt() and FromPods were already verified by CanPodPreemptOthers().
	preemptorCfg := qp.queue.PreemptionConfig()
	if !preemptorCfg.Preempts.ToPods.Matches(labels.Set(victim.Labels)) {
		return false
	}

	// Check if victim matches preemptor (ingress / preemptedBy rules).
	victimQ := qp.queueMgr.Get(victim)
	if victimQ == nil {
		return false
	}

	// Is victim queue a different queue than preemptor using above its guaranteed quota?
	// Does not apply if it's the same queue; can preempt within the same queue when below guarantee.
	if qp.queue.Name() != victimQ.Name() {
		victimRes := alloc.PodRequest(victim)
		if !victimQ.Quota().IsOverGuaranteeFor(victimRes) {
			return false
		}
	}

	victimPreemptionCfg := victimQ.PreemptionConfig()
	// Can victimQ be preempted at all?
	if !victimPreemptionCfg.PreemptedBy.CanBePreempted() {
		return false
	}
	// Does victimQ allow victim pod be preempted at all?
	if !victimPreemptionCfg.PreemptedBy.ToPods.Matches(labels.Set(victim.Labels)) {
		return false
	}
	// Can victimQ's pods be preempted by preemptor pod specifically?
	if !victimPreemptionCfg.PreemptedBy.FromPods.Matches(labels.Set(qp.pod.Labels)) {
		return false
	}

	return true
}

func (qp queuePreemptEvaluator) WouldBeOverMaxQuota() bool {
	if qp.pod == nil || qp.queue == nil {
		return false
	}

	return qp.queue.Quota().WouldPutOverMax(qp.requestedRes)
}

type vanillaPreemptEvaluator struct {
	pod     *corev1.Pod
	podPrio int32
}

func (vp vanillaPreemptEvaluator) FindPotentialPreemptVictims(pods []fwk.PodInfo) []fwk.PodInfo {
	if !vp.CanPodPreemptOthers() {
		return nil
	}

	var potentialVictims []fwk.PodInfo
	for _, victimInfo := range pods {
		if vp.CanPreemptPod(victimInfo.GetPod()) {
			potentialVictims = append(potentialVictims, victimInfo)
		}
	}
	return potentialVictims
}

func (vp vanillaPreemptEvaluator) CanPodPreemptOthers() bool {
	return podutil.PolicyAllowsPreemption(vp.pod)
}

func (vp vanillaPreemptEvaluator) CanPreemptPod(victim *corev1.Pod) bool {
	if victim == nil {
		return false
	}

	if !vp.CanPodPreemptOthers() {
		return false
	}

	if corev1helpers.PodPriority(victim) >= vp.podPrio {
		// Not a victim if it's same or higher priority than the preemptor.
		// This is a hard requirement to prevent endless preemption loop.
		return false
	}

	if podutil.GetQueueName(victim) != "" {
		// Not a victim for vanilla preemption path if it belongs to a queue.
		return false
	}

	return true
}

func (vp vanillaPreemptEvaluator) WouldBeOverMaxQuota() bool {
	return false
}

// noopPreemptEvaluator denies all preemption (e.g. nil pod or unresolved queue).
type noopPreemptEvaluator struct{}

func (noopPreemptEvaluator) FindPotentialPreemptVictims(pods []fwk.PodInfo) []fwk.PodInfo { return nil }
func (noopPreemptEvaluator) CanPodPreemptOthers() bool                                    { return false }
func (noopPreemptEvaluator) CanPreemptPod(*corev1.Pod) bool                               { return false }
func (noopPreemptEvaluator) WouldBeOverMaxQuota() bool                                    { return false }
