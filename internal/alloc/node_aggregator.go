package alloc

import (
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// NodeAggregator aggregates resources across nodes.
type NodeAggregator struct {
	resByNodeID map[types.UID]Resources
	total       Resources
	lock        sync.RWMutex
	getNodeRes  func(*corev1.Node) corev1.ResourceList
}

// NewNodeAllocatableAggregator creates a new [NodeAggregator] that aggregates
// allocatable resources of nodes.
func NewNodeAllocatableAggregator(nodes ...*corev1.Node) *NodeAggregator {
	counter := &NodeAggregator{
		resByNodeID: make(map[types.UID]Resources),
		total:       make(Resources),
		getNodeRes: func(node *corev1.Node) corev1.ResourceList {
			return node.Status.Allocatable
		},
	}

	counter.PutAll(nodes)

	return counter
}

// GetTotal gets the total count of resources counted.
func (counter *NodeAggregator) GetTotal() Resources {
	counter.lock.RLock()
	defer counter.lock.RUnlock()

	return counter.total.Clone()
}

// Put adds or updates the node in the counter.
func (counter *NodeAggregator) Put(node *corev1.Node) {
	counter.lock.Lock()
	defer counter.lock.Unlock()

	counter.deleteNoLock(node)
	counter.addNoLock(node)
}

// PutAll adds or updates each node in the counter.
func (counter *NodeAggregator) PutAll(nodes []*corev1.Node) {
	counter.lock.Lock()
	defer counter.lock.Unlock()

	for _, node := range nodes {
		counter.deleteNoLock(node)
		counter.addNoLock(node)
	}
}

// Delete removes a node from the counter.
func (counter *NodeAggregator) Delete(node *corev1.Node) {
	counter.lock.Lock()
	defer counter.lock.Unlock()

	counter.deleteNoLock(node)
}

func (counter *NodeAggregator) addNoLock(node *corev1.Node) {
	if node == nil {
		return
	}
	if _, exists := counter.resByNodeID[node.UID]; exists {
		return
	}

	res := FromResourceList(counter.getNodeRes(node))
	counter.resByNodeID[node.UID] = res
	counter.total.Add(res)
}

func (counter *NodeAggregator) deleteNoLock(node *corev1.Node) {
	if node == nil {
		return
	}
	prevRes, exists := counter.resByNodeID[node.UID]
	if !exists {
		return
	}

	delete(counter.resByNodeID, node.UID)
	counter.total.Sub(prevRes)
}
