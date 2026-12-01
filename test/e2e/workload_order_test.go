//go:build e2e

package e2e_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kaschnit/qsched/apis/scheduling"
	schedulingv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	"github.com/kaschnit/qsched/internal/testutil/kassert"
	"github.com/kaschnit/qsched/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

const testGPU corev1.ResourceName = "example.com/gpu"
const testWorkloadLabel = "test.qsched.io/workload"

func createWorkloadPod(t *testing.T, h *kubetest.Harness, queue, priority, order, workload string) *corev1.Pod {
	t.Helper()

	opts := []kubetest.PodOption{
		kubetest.WithPriorityClass(priority),
		kubetest.WithDummyContainer(corev1.ResourceList{testGPU: resource.MustParse("1")}),
		func(pod *corev1.Pod) {
			if pod.Labels == nil {
				pod.Labels = make(map[string]string)
			}
			if queue != "" {
				pod.Labels[scheduling.LabelKeyQueue] = queue
			}
			if order != "" {
				pod.Labels[scheduling.LabelKeyWorkloadOrder] = order
			}
			if workload != "" {
				pod.Labels[testWorkloadLabel] = workload
			}
		},
	}
	return h.CreatePod(t, opts...)
}

func addGPUs(t *testing.T, h *kubetest.Harness, count int64) {
	t.Helper()

	node := h.CreateNodes(t, 1)[0]
	h.AddNodeResources(t, node.Name, corev1.ResourceList{testGPU: *resource.NewQuantity(count, resource.DecimalSI)})
	require.Eventually(t, func() bool {
		info, err := h.Scheduler.Cache.GetNode(node.Name)
		return err == nil && info.GetAllocatable().GetScalarResources()[testGPU] == count
	}, 15*time.Second, 25*time.Millisecond, "scheduler did not observe GPU capacity")
}

func waitActivePods(t *testing.T, h *kubetest.Harness, expected ...*corev1.Pod) {
	t.Helper()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		active := h.Scheduler.SchedulingQueue.PodsInActiveQ()
		for _, pod := range expected {
			assert.True(c, slices.ContainsFunc(active, func(p *corev1.Pod) bool {
				return p.UID == pod.UID &&
					p.Labels[scheduling.LabelKeyWorkloadOrder] == pod.Labels[scheduling.LabelKeyWorkloadOrder]
			}), "pod %s with current workload order is not active", pod.Name)
		}
	}, 15*time.Second, 25*time.Millisecond)
}

func TestWorkloadOrdering(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	t.Run("priority and order across queues", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		addGPUs(t, h, 4)
		h.CreatePriorityClasses(t,
			kubetest.NewPC("normal", 50, false),
			kubetest.NewPC("high", 100, false))
		h.CreateQueues(t,
			newQueue("queue-a", corev1.ResourceList{testGPU: resource.MustParse("4")}, schedulingv1.PreemptionSpec{}),
			newQueue("queue-b", corev1.ResourceList{testGPU: resource.MustParse("4")}, schedulingv1.PreemptionSpec{}),
		)

		later := createWorkloadPod(t, h, "queue-b", "normal", "20", "")
		unordered := createWorkloadPod(t, h, "queue-a", "normal", "", "")
		earlier := createWorkloadPod(t, h, "queue-a", "normal", "10", "")
		high := createWorkloadPod(t, h, "queue-b", "high", "", "")
		waitActivePods(t, h, later, unordered, earlier, high)

		for _, pod := range []*corev1.Pod{high, earlier, later, unordered} {
			h.ScheduleOne(t)
			h.WaitBoundPod(t, pod)
		}
	})

	t.Run("updating the label reorders an active pod", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		addGPUs(t, h, 2)
		h.CreatePriorityClasses(t, kubetest.NewPC("normal", 50, false))

		updated := createWorkloadPod(t, h, "", "normal", "20", "")
		other := createWorkloadPod(t, h, "", "normal", "10", "")
		waitActivePods(t, h, updated, other)

		updated.Labels[scheduling.LabelKeyWorkloadOrder] = "1"
		updated = h.UpdatePod(t, updated)
		waitActivePods(t, h, updated, other)
		h.ScheduleOne(t)
		h.WaitBoundPod(t, updated)

		got, err := h.GetPod(t.Context(), other.Name)
		require.NoError(t, err)
		assert.Empty(t, got.Spec.NodeName)
	})

	t.Run("retry after GPU capacity is freed", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		addGPUs(t, h, 1)
		h.CreatePriorityClasses(t, kubetest.NewPC("normal", 50, false))

		blocker := createWorkloadPod(t, h, "", "normal", "", "")
		waitActivePods(t, h, blocker)
		h.ScheduleOne(t)
		h.WaitBoundPod(t, blocker)

		later := createWorkloadPod(t, h, "", "normal", "20", "")
		earlier := createWorkloadPod(t, h, "", "normal", "10", "")
		waitActivePods(t, h, later, earlier)
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		for _, pod := range []*corev1.Pod{earlier, later} {
			kassert.Eventually(t, func(c *assert.CollectT) {
				got, err := h.GetPod(t.Context(), pod.Name)
				require.NoError(c, err)
				kassert.PodUnschedulable(c, got)
			})
		}

		h.DeletePod(t, blocker.Name)
		waitActivePods(t, h, earlier, later)
		h.ScheduleOne(t)
		h.WaitBoundPod(t, earlier)
		got, err := h.GetPod(t.Context(), later.Name)
		require.NoError(t, err)
		assert.Empty(t, got.Spec.NodeName)
	})
}

func TestWorkloadOrderUnderContention(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)
	h := kubetest.NewHarness(t, cluster)
	addGPUs(t, h, 2)
	h.CreatePriorityClasses(t,
		kubetest.NewPC("normal", 50, false),
		kubetest.NewPC("low", 40, false))

	type workload struct {
		name     string
		priority string
		order    string
	}
	workloads := []workload{
		{
			name:     "earlier",
			priority: "normal",
			order:    "10",
		},
		{
			name:     "later",
			priority: "normal",
			order:    "20",
		},
		{
			name:     "lower-priority",
			priority: "low",
			order:    "1",
		},
	}
	byName := make(map[string]workload, len(workloads))
	var initial []*corev1.Pod
	for _, w := range workloads {
		byName[w.name] = w
		for range 4 {
			initial = append(initial, createWorkloadPod(t, h, "", w.priority, w.order, w.name))
		}
	}
	waitActivePods(t, h, initial...)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			h.Scheduler.ScheduleOne(ctx)
		}
	}()
	defer func() {
		cancel()
		h.CloseSchedulingQueue()
		<-done
	}()

	seenUnschedulable := make(map[types.UID]bool)
	listBound := func(c *assert.CollectT) []*corev1.Pod {
		pods, err := h.ListPods(t.Context())
		require.NoError(c, err)
		var bound []*corev1.Pod
		for i := range pods.Items {
			pod := &pods.Items[i]
			if slices.ContainsFunc(pod.Status.Conditions, func(cond corev1.PodCondition) bool {
				return cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse &&
					cond.Reason == corev1.PodReasonUnschedulable
			}) {
				seenUnschedulable[pod.UID] = true
			}
			if pod.Spec.NodeName != "" && pod.DeletionTimestamp == nil {
				bound = append(bound, pod)
			}
		}
		slices.SortFunc(bound, func(a, b *corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
		return bound
	}

	var bound []*corev1.Pod
	kassert.Eventually(t, func(c *assert.CollectT) {
		bound = listBound(c)
		assert.Len(c, bound, 2)
		assert.Len(c, seenUnschedulable, len(initial)-2, "expected all remaining pods to encounter GPU contention")
	}, kassert.WithTimeout(30*time.Second), kassert.WithPollInterval(25*time.Millisecond))

	const rounds = 20
	assignments := make(map[string]int)
	retriedAssignments := 0
	for round := range rounds {
		completed := bound[round%len(bound)]
		w, ok := byName[completed.Labels[testWorkloadLabel]]
		require.True(t, ok)

		h.DeletePod(t, completed.Name)

		var replacement *corev1.Pod
		kassert.Eventually(t, func(c *assert.CollectT) {
			current := listBound(c)
			require.Len(c, current, 2)
			replacement = nil
			for _, pod := range current {
				if pod.UID != completed.UID && !slices.ContainsFunc(bound, func(old *corev1.Pod) bool {
					return old.UID == pod.UID
				}) {
					replacement = pod
				}
			}
			require.NotNil(c, replacement, "expected a new GPU assignment")
			bound = current
		}, kassert.WithTimeout(30*time.Second), kassert.WithPollInterval(25*time.Millisecond))

		name := replacement.Labels[testWorkloadLabel]
		_, ok = byName[name]
		require.True(t, ok, "unexpected workload %q", name)
		assignments[name]++
		if seenUnschedulable[replacement.UID] {
			retriedAssignments++
		}
		createWorkloadPod(t, h, "", w.priority, w.order, w.name)
	}

	equalPriority := assignments["earlier"] + assignments["later"]
	assert.Positive(t, retriedAssignments, "expected at least one previously unschedulable pod to bind")
	t.Logf("GPU assignments over %d releases: earlier=%d later=%d lower-priority=%d; previously unschedulable=%d",
		rounds, assignments["earlier"], assignments["later"], assignments["lower-priority"], retriedAssignments)
	if equalPriority > 0 {
		t.Logf("earlier workload share among equal-priority assignments: %.1f%%",
			100*float64(assignments["earlier"])/float64(equalPriority))
	} else {
		t.Log("no equal-priority assignments observed")
	}
}
