package alloc

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// ClusterResourceTracker tracks the total available resources in the
// cluster by watching cluster nodes.
type ClusterResourceTracker struct {
	counter *NodeAggregator
}

// NewClusterResourceTracker creates a new [ClusterResourceTracker].
func NewClusterResourceTracker(
	ctx context.Context,
	informerFactory informers.SharedInformerFactory,
) (*ClusterResourceTracker, error) {
	counter := ClusterResourceTracker{
		counter: NewNodeAllocatableAggregator(),
	}

	nodeInformer := informerFactory.Core().V1().Nodes().Informer()
	if _, err := nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    counter.addNode,
		UpdateFunc: counter.updateNode,
		DeleteFunc: counter.deleteNode,
	}); err != nil {
		return nil, err
	}

	informerFactory.Start(ctx.Done())
	cache.WaitForCacheSync(ctx.Done(), nodeInformer.HasSynced)

	return &counter, nil
}

// GetTotal gets the total count of resources tracked in the cluster.
func (tracker *ClusterResourceTracker) GetTotal() Resources {
	return tracker.counter.GetTotal()
}

func (tracker *ClusterResourceTracker) addNode(obj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	node, ok := obj.(*corev1.Node)
	if !ok {
		logger.Info("failed to handle node added, got unexpected object",
			"obj", obj)
	}

	logger.Info("handling node added",
		"node", klog.KObj(node))

	tracker.counter.Put(node)
}

func (tracker *ClusterResourceTracker) updateNode(oldObj, newObj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	oldNode, ok := oldObj.(*corev1.Node)
	if !ok {
		logger.Info("failed to handle node updated, got unexpected old object",
			"oldObj", oldObj)
		return
	}

	newNode, ok := newObj.(*corev1.Node)
	if !ok {
		logger.Info("failed to handle node updated, got unexpected new object",
			"newObj", newObj)
		return
	}

	logger.Info("handling node updated",
		"oldNode", klog.KObj(oldNode),
		"newNode", klog.KObj(newNode))

	if !ResourceListsEqual(oldNode.Status.Allocatable, newNode.Status.Allocatable) {
		tracker.counter.Put(newNode)
	}
}

func (tracker *ClusterResourceTracker) deleteNode(obj any) {
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	node, ok := obj.(*corev1.Node)
	if !ok {
		logger.Info("failed to handle node deleted, got unexpected object",
			"obj", obj)
	}

	logger.Info("handling node deleted",
		"node", klog.KObj(node))

	tracker.counter.Delete(node)
}
