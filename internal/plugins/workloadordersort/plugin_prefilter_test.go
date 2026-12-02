//go:build unit

package workloadordersort

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	configv1 "github.com/kaschnit/qsched/apis/config/v1"
	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

type preFilterTestHandle struct {
	fwk.Handle
	factory   informers.SharedInformerFactory
	recorder  events.EventRecorderLogger
	activated []map[string]*corev1.Pod
}

func (h *preFilterTestHandle) SharedInformerFactory() informers.SharedInformerFactory {
	return h.factory
}

func (h *preFilterTestHandle) EventRecorder() events.EventRecorderLogger {
	return h.recorder
}

func (h *preFilterTestHandle) ProfileName() string {
	return "qsched"
}

func (h *preFilterTestHandle) Activate(_ klog.Logger, pods map[string]*corev1.Pod) {
	copied := make(map[string]*corev1.Pod, len(pods))
	maps.Copy(copied, pods)
	h.activated = append(h.activated, copied)
}

func pendingPod(name string, priority int32, order string) *corev1.Pod {
	pod := &corev1.Pod{
		Name:      name,
		Namespace: "default",
		UID:       types.UID(name + "-uid"),
		Spec: corev1.PodSpec{
			SchedulerName: "qsched",
			Priority:      new(priority),
		},
	}
	if order != "" {
		pod.Labels = map[string]string{scheduling.LabelKeyWorkloadOrder: order}
	}
	return pod
}

func rawPluginArgs(t *testing.T, args configv1.WorkloadOrderSortArgs) runtime.Object {
	t.Helper()
	raw, err := json.Marshal(&args)
	require.NoError(t, err)
	return &runtime.Unknown{Raw: raw}
}

func newSyncedPlugin(t *testing.T, args runtime.Object, pods ...*corev1.Pod) (*Plugin, *preFilterTestHandle, informers.SharedInformerFactory) {
	t.Helper()

	objs := make([]runtime.Object, len(pods))
	for i, pod := range pods {
		objs[i] = pod
	}
	client := fake.NewSimpleClientset(objs...)
	factory := informers.NewSharedInformerFactory(client, 0)
	handle := &preFilterTestHandle{
		factory:  factory,
		recorder: events.NewFakeRecorder(10),
	}

	rawPlugin, err := NewPlugin(t.Context(), args, handle)
	require.NoError(t, err)
	plugin, ok := rawPlugin.(*Plugin)
	require.True(t, ok)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())

	return plugin, handle, factory
}

func TestPreFilterDisabledViaArgs(t *testing.T) {
	favored := pendingPod("favored", 50, "10")
	unfavored := pendingPod("unfavored", 50, "20")

	args := rawPluginArgs(t, configv1.WorkloadOrderSortArgs{
		PreFilterActivate: configv1.PreFilterActivateConfig{
			Enabled: new(false),
		},
	})
	plugin, handle, _ := newSyncedPlugin(t, args, favored, unfavored)

	res, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	assert.Nil(t, res)
	assert.True(t, status.IsSuccess())
	assert.Empty(t, handle.activated)

	evts, err := plugin.EventsToRegister(t.Context())
	require.NoError(t, err)
	assert.Empty(t, evts)
}

func TestNewRejectsNonPositiveMaxPodsToActivate(t *testing.T) {
	factory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
	handle := &preFilterTestHandle{
		factory:  factory,
		recorder: events.NewFakeRecorder(10),
	}

	args := rawPluginArgs(t, configv1.WorkloadOrderSortArgs{
		PreFilterActivate: configv1.PreFilterActivateConfig{
			MaxPodsToActivate: new(int32(0)),
		},
	})
	_, err := NewPlugin(t.Context(), args, handle)
	require.ErrorContains(t, err, "maxPodsToActivate must be positive")
}

func TestPreFilterYieldsActivatesOncePerEpochAndReactsToRelease(t *testing.T) {
	favored := pendingPod("favored", 50, "10")
	unfavored := pendingPod("unfavored", 50, "20")
	gated := pendingPod("gated", 50, "5")
	gated.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "wait"}}

	running := pendingPod("running", 50, "1")
	running.Spec.NodeName = "node-1"

	plugin, handle, _ := newSyncedPlugin(t, nil, favored, unfavored, gated, running)

	// Unfavored pod yields and activates favored (skipping gated and already-bound pods) + itself.
	_, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	assert.Equal(t, yieldPreFilterMessage, status.Message())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/favored", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[0])))

	// Second PreFilter for unfavored in the same epoch does NOT re-activate favored,
	// even if favored never reached PreFilter (loop-prevention guarantee).
	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	assert.True(t, status.IsSuccess())
	assert.Len(t, handle.activated, 1)

	// Deleting an assigned pod bumps releaseEpoch, allowing favored to be activated again.
	plugin.activator.onPodDelete(running)
	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 2)
	assert.ElementsMatch(t, []string{"default/favored", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[1])))
}

func TestPreFilterRespectsMaxPodsToActivateAndPrecedenceOrder(t *testing.T) {
	p1 := pendingPod("p1", 50, "1")
	p2 := pendingPod("p2", 50, "2")
	p3 := pendingPod("p3", 50, "3")
	unfavored := pendingPod("unfavored", 50, "10")

	args := rawPluginArgs(t, configv1.WorkloadOrderSortArgs{
		PreFilterActivate: configv1.PreFilterActivateConfig{
			MaxPodsToActivate: new(int32(2)),
		},
	})
	plugin, handle, _ := newSyncedPlugin(t, args, p3, p1, p2, unfavored)

	_, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/p1", "default/p2", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[0])))
}
