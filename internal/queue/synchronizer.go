package queue

import (
	"context"

	schedv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	schedinformers "github.com/kaschnit/qsched/client/informers/externalversions"
	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// Synchronizer keeps a [Manager] in sync with cluster Queue and bound Pod state.
type Synchronizer struct {
	queueMgr *Manager
}

// NewSynchronizer creates a new [Synchronizer].
func NewSynchronizer(
	ctx context.Context,
	queueMgr *Manager,
	informerFactory informers.SharedInformerFactory,
	schedInformerFactory schedinformers.SharedInformerFactory,
) (*Synchronizer, error) {
	syn := Synchronizer{
		queueMgr: queueMgr,
	}

	queueInformer := schedInformerFactory.Scheduling().V1().Queues().Informer()
	if _, err := queueInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    syn.addQueue,
		UpdateFunc: syn.updateQueue,
		DeleteFunc: syn.deleteQueue,
	}); err != nil {
		return nil, err
	}

	schedInformerFactory.Start(ctx.Done())
	cache.WaitForCacheSync(ctx.Done(), queueInformer.HasSynced)

	podInformer := informerFactory.Core().V1().Pods().Informer()
	if _, err := podInformer.AddEventHandler(
		cache.FilteringResourceEventHandler{
			FilterFunc: isBoundPodObj,
			Handler: cache.ResourceEventHandlerFuncs{
				AddFunc:    syn.addPod,
				UpdateFunc: syn.updatePod,
				DeleteFunc: syn.deletePod,
			},
		},
	); err != nil {
		return nil, err
	}

	informerFactory.Start(ctx.Done())
	cache.WaitForCacheSync(ctx.Done(), podInformer.HasSynced)

	return &syn, nil
}

func isBoundPodObj(obj any) bool {
	pod, ok := unwrapObject[corev1.Pod](obj)
	return ok && len(pod.Spec.NodeName) > 0
}

func unwrapObject[T any](obj any) (*T, bool) {
	switch t := obj.(type) {
	case *T:
		return t, t != nil
	case cache.DeletedFinalStateUnknown:
		v, ok := t.Obj.(*T)
		return v, ok && v != nil
	default:
		return nil, false
	}
}

func (syn *Synchronizer) addQueue(obj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	queueObj, ok := unwrapObject[schedv1.Queue](obj)
	if !ok {
		logger.Info("failed to handle queue added, got unexpected object",
			"obj", obj)
		return
	}

	logger.Info("handling queue added",
		"queue", klog.KObj(queueObj))

	preemptionCfg, err := NewPreemptionConfigFromSpec(queueObj.Spec.Preemption)
	if err != nil {
		logger.Error(err, "invalid spec.preemption",
			"preemptionSpec", queueObj.Spec.Preemption)
	}

	syn.queueMgr.Update(queueObj.Name,
		WithQuotaMax(alloc.FromResourceList(queueObj.Spec.Quota.Max)),
		WithQuotaGuaranteed(alloc.FromResourceList(queueObj.Spec.Quota.Guaranteed)),
		WithLabels(labels.Set(queueObj.Labels)),
		WithPreemptionConfig(preemptionCfg))
}

func (syn *Synchronizer) updateQueue(oldObj, newObj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	oldQueue, ok := unwrapObject[schedv1.Queue](oldObj)
	if !ok {
		logger.Info("failed to handle queue updated, got unexpected old object",
			"oldObj", oldObj)
		return
	}

	newQueue, ok := unwrapObject[schedv1.Queue](newObj)
	if !ok {
		logger.Info("failed to handle queue updated, got unexpected new object",
			"newObj", newObj)
		return
	}

	logger.Info("handling queue updated",
		"oldQueue", klog.KObj(oldQueue),
		"newQueue", klog.KObj(newQueue))

	preemptionCfg, err := NewPreemptionConfigFromSpec(newQueue.Spec.Preemption)
	if err != nil {
		logger.Error(err, "invalid spec.preemption",
			"preemptionSpec", newQueue.Spec.Preemption)
	}

	syn.queueMgr.Update(newQueue.Name,
		WithQuotaMax(alloc.FromResourceList(newQueue.Spec.Quota.Max)),
		WithQuotaGuaranteed(alloc.FromResourceList(newQueue.Spec.Quota.Guaranteed)),
		WithLabels(labels.Set(newQueue.Labels)),
		WithPreemptionConfig(preemptionCfg))
}

func (syn *Synchronizer) deleteQueue(obj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	queueObj, ok := unwrapObject[schedv1.Queue](obj)
	if !ok {
		logger.Info("failed to handle queue deleted, got unexpected object",
			"obj", obj)
		return
	}

	logger.Info("handling queue deleted",
		"queue", klog.KObj(queueObj))

	syn.queueMgr.Delete(queueObj.Name)
}

func (syn *Synchronizer) addPod(obj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	pod, ok := unwrapObject[corev1.Pod](obj)
	if !ok {
		logger.Info("failed to handle pod added, got unexpected object",
			"obj", obj)
		return
	}

	if podutil.IsTerminal(pod) {
		return
	}

	if err := syn.queueMgr.AddPodIfNotPresent(pod); err != nil {
		logger.Error(err, "Failed to add Pod to its associated quota",
			"pod", klog.KObj(pod))
	}
}

func (syn *Synchronizer) updatePod(oldObj, newObj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	oldPod, ok := unwrapObject[corev1.Pod](oldObj)
	if !ok {
		logger.Info("failed to handle pod updated, got unexpected old object",
			"oldObj", oldObj)
		return
	}

	newPod, ok := unwrapObject[corev1.Pod](newObj)
	if !ok {
		logger.Info("failed to handle pod updated, got unexpected new object",
			"newObj", newObj)
		return
	}

	if podutil.IsTerminal(oldPod) || podutil.IsNonTerminal(newPod) {
		return
	}

	if err := syn.queueMgr.DeletePodIfPresent(newPod); err != nil {
		logger.Error(err, "Failed to delete Pod from its associated quota",
			"pod", klog.KObj(newPod))
	}
}

func (syn *Synchronizer) deletePod(obj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	pod, ok := unwrapObject[corev1.Pod](obj)
	if !ok {
		logger.Info("failed to handle pod deleted, got unexpected object",
			"obj", obj)
		return
	}

	if err := syn.queueMgr.DeletePodIfPresent(pod); err != nil {
		logger.Error(err, "Failed to delete Pod from its associated quota",
			"pod", klog.KObj(pod))
	}
}
