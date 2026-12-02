//go:build e2e

package e2e_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	configv1 "github.com/kaschnit/qsched/apis/config/v1"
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
	return createWorkloadPodWithGPUs(t, h, queue, priority, order, workload, "1")
}

func createWorkloadPodWithGPUs(t *testing.T, h *kubetest.Harness, queue, priority, order, workload, gpuQty string) *corev1.Pod {
	t.Helper()

	opts := []kubetest.PodOption{
		kubetest.WithPriorityClass(priority),
		kubetest.WithDummyContainer(corev1.ResourceList{testGPU: resource.MustParse(gpuQty)}),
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
	addMultiNodeGPUs(t, h, 1, count)
}

func addMultiNodeGPUs(t *testing.T, h *kubetest.Harness, nodeCount int, gpusPerNode int64) {
	t.Helper()

	nodes := h.CreateNodes(t, nodeCount)
	for _, node := range nodes {
		h.AddNodeResources(t, node.Name, corev1.ResourceList{
			testGPU: *resource.NewQuantity(gpusPerNode, resource.DecimalSI),
		})
	}
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			info, err := h.Scheduler.Cache.GetNode(node.Name)
			if err != nil || info.GetAllocatable().GetScalarResources()[testGPU] != gpusPerNode {
				return false
			}
		}
		return true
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

func withPreFilterActivate(enabled bool) kubetest.HarnessOption {
	return kubetest.WithWorkloadOrderSortArgs(configv1.WorkloadOrderSortArgs{
		PreFilterActivate: configv1.PreFilterActivateConfig{
			Enabled: new(enabled),
		},
	})
}

func startSchedulerLoop(t *testing.T, h *kubetest.Harness) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			h.Scheduler.ScheduleOne(ctx)
		}
	}()
	t.Cleanup(func() {
		cancel()
		h.CloseSchedulingQueue()
		<-done
	})
}

func filterBoundPods(pods []corev1.Pod) []*corev1.Pod {
	var bound []*corev1.Pod
	for i := range pods {
		pod := &pods[i]
		if pod.Spec.NodeName != "" && pod.DeletionTimestamp == nil {
			bound = append(bound, pod)
		}
	}
	slices.SortFunc(bound, func(a, b *corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return bound
}

func waitBoundCount(t *testing.T, h *kubetest.Harness, want int) []*corev1.Pod {
	t.Helper()

	var bound []*corev1.Pod
	kassert.Eventually(t, func(c *assert.CollectT) {
		pods, err := h.ListPods(t.Context())
		require.NoError(c, err)
		bound = filterBoundPods(pods.Items)
		assert.Len(c, bound, want)
	}, kassert.WithTimeout(30*time.Second), kassert.WithPollInterval(25*time.Millisecond))
	return bound
}

// TestWorkloadOrderPreFilterActivation verifies that WorkloadOrderSort's PreFilter
// activation prevents higher workload-order pods from skipping ahead of lower
// workload-order pods sitting in kube-scheduler's backoffQ under contention,
// without starving feasible pods when higher-precedence pods cannot fit.
func TestWorkloadOrderPreFilterActivation(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	// Submits a large backlog of earlier (order=10) pods that saturate the cluster and
	// build up exponential retry backoff, then submits later (order=20) pods alongside
	// steady completions and ongoing later-pod arrivals.
	runBackoffContention := func(t *testing.T, opts ...kubetest.HarnessOption) (earlierAssigned, laterAssigned int) {
		t.Helper()

		h := kubetest.NewHarness(t, cluster, opts...)
		const gpus = 4
		const backlogSize = 40
		addGPUs(t, h, gpus)
		h.CreatePriorityClasses(t, kubetest.NewPC("normal", 50, false))

		var initialEarlier []*corev1.Pod
		for range backlogSize {
			initialEarlier = append(initialEarlier, createWorkloadPod(t, h, "", "normal", "10", "earlier"))
		}
		waitActivePods(t, h, initialEarlier...)
		startSchedulerLoop(t, h)

		// Wait for all GPUs to be filled and remaining earlier pods to fail scheduling once.
		kassert.Eventually(t, func(c *assert.CollectT) {
			pods, err := h.ListPods(t.Context())
			require.NoError(c, err)
			bound := filterBoundPods(pods.Items)
			unsched := 0
			for i := range pods.Items {
				if slices.ContainsFunc(pods.Items[i].Status.Conditions, func(cond corev1.PodCondition) bool {
					return cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse &&
						cond.Reason == corev1.PodReasonUnschedulable
				}) {
					unsched++
				}
			}
			assert.Len(c, bound, gpus)
			assert.Equal(c, backlogSize-gpus, unsched)
		}, kassert.WithTimeout(30*time.Second), kassert.WithPollInterval(25*time.Millisecond))

		// Complete a few earlier pods so the remaining earlier backlog accumulates retry backoff.
		for i := range 4 {
			bound := waitBoundCount(t, h, gpus)
			h.DeletePod(t, bound[i%len(bound)].Name)
			time.Sleep(150 * time.Millisecond)
		}

		seenBound := make(map[types.UID]bool)
		for _, pod := range waitBoundCount(t, h, gpus) {
			seenBound[pod.UID] = true
		}

		// Submit a later workload while earlier pods are still backed off, then complete pods
		// every 100ms while continuing to submit fresh later pods directly into activeQ.
		for range backlogSize {
			createWorkloadPod(t, h, "", "normal", "20", "later")
		}

		tally := func(bound []*corev1.Pod) {
			for _, pod := range bound {
				if seenBound[pod.UID] {
					continue
				}
				seenBound[pod.UID] = true
				switch pod.Labels[testWorkloadLabel] {
				case "earlier":
					earlierAssigned++
				case "later":
					laterAssigned++
				}
			}
		}

		const completions = 24
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		for i := range completions {
			<-ticker.C
			pods, err := h.ListPods(t.Context())
			require.NoError(t, err)
			bound := filterBoundPods(pods.Items)
			tally(bound)
			if len(bound) > 0 {
				h.DeletePod(t, bound[i%len(bound)].Name)
			}
			createWorkloadPod(t, h, "", "normal", "20", "later")
		}

		tally(waitBoundCount(t, h, gpus))
		t.Logf("assignments under contention: earlier=%d later=%d", earlierAssigned, laterAssigned)
		return earlierAssigned, laterAssigned
	}

	t.Run("prevents backoffQ leakage when enabled", func(t *testing.T) {
		earlier, later := runBackoffContention(t)
		assert.Positive(t, earlier, "expected earlier workload pods to be scheduled")
		assert.Zero(t, later, "expected no later workload pods to skip ahead of earlier pods")
	})

	t.Run("reproduces backoffQ leakage when disabled via args", func(t *testing.T) {
		_, later := runBackoffContention(t, withPreFilterActivate(false))
		assert.Positive(t, later, "expected backoffQ leakage when preFilterActivate is disabled")
	})

	t.Run("preserves order across multiple nodes with bursty completions and concurrent arrivals", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		const nodeCount = 4
		const gpusPerNode = 2
		const totalGPUs = nodeCount * gpusPerNode
		const earlierBacklog = 80
		const initialLater = 40
		addMultiNodeGPUs(t, h, nodeCount, gpusPerNode)
		h.CreatePriorityClasses(t, kubetest.NewPC("normal", 50, false))

		var initialEarlier []*corev1.Pod
		for range earlierBacklog {
			initialEarlier = append(initialEarlier, createWorkloadPod(t, h, "", "normal", "10", "earlier"))
		}
		waitActivePods(t, h, initialEarlier...)
		startSchedulerLoop(t, h)

		waitBoundCount(t, h, totalGPUs)
		for range 4 {
			bound := waitBoundCount(t, h, totalGPUs)
			h.DeletePod(t, bound[0].Name)
			h.DeletePod(t, bound[1].Name)
			time.Sleep(150 * time.Millisecond)
		}

		seenBound := make(map[types.UID]bool)
		for _, pod := range waitBoundCount(t, h, totalGPUs) {
			seenBound[pod.UID] = true
		}

		for range initialLater {
			createWorkloadPod(t, h, "", "normal", "20", "later")
		}

		arrivalCtx, stopArrivals := context.WithCancel(t.Context())
		arrivalsDone := make(chan struct{})
		go func() {
			defer close(arrivalsDone)
			tkr := time.NewTicker(40 * time.Millisecond)
			defer tkr.Stop()
			for {
				select {
				case <-arrivalCtx.Done():
					return
				case <-tkr.C:
					if arrivalCtx.Err() == nil {
						createWorkloadPod(t, h, "", "normal", "20", "later")
					}
				}
			}
		}()

		earlierAssigned, laterAssigned := 0, 0
		tally := func(bound []*corev1.Pod) {
			for _, pod := range bound {
				if seenBound[pod.UID] {
					continue
				}
				seenBound[pod.UID] = true
				switch pod.Labels[testWorkloadLabel] {
				case "earlier":
					earlierAssigned++
				case "later":
					laterAssigned++
				}
			}
		}

		const bursts = 20
		const podsPerBurst = 2
		ticker := time.NewTicker(80 * time.Millisecond)
		defer ticker.Stop()
		for i := range bursts {
			<-ticker.C
			pods, err := h.ListPods(t.Context())
			require.NoError(t, err)
			bound := filterBoundPods(pods.Items)
			tally(bound)
			for k := 0; k < podsPerBurst && k < len(bound); k++ {
				h.DeletePod(t, bound[(i*podsPerBurst+k)%len(bound)].Name)
			}
		}
		stopArrivals()
		<-arrivalsDone

		tally(waitBoundCount(t, h, totalGPUs))
		t.Logf("multi-node burst assignments: earlier=%d later=%d", earlierAssigned, laterAssigned)
		assert.Positive(t, earlierAssigned)
		assert.Zero(t, laterAssigned, "expected no later workload pods to skip ahead of earlier pods")
	})

	t.Run("does not starve feasible lower-precedence pods when higher-precedence pods cannot fit", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		const nodeCount = 2
		const gpusPerNode = 4
		const totalGPUs = nodeCount * gpusPerNode
		const infeasibleEarlier = 20
		const feasibleLater = 40
		addMultiNodeGPUs(t, h, nodeCount, gpusPerNode)
		h.CreatePriorityClasses(t, kubetest.NewPC("normal", 50, false))

		// Earlier pods request 8 GPUs each and can never fit on 4-GPU nodes;
		// later pods request 1 GPU each and should schedule without starvation.
		var initial []*corev1.Pod
		for range infeasibleEarlier {
			initial = append(initial, createWorkloadPodWithGPUs(t, h, "", "normal", "10", "infeasible-earlier", "8"))
		}
		for range feasibleLater {
			initial = append(initial, createWorkloadPodWithGPUs(t, h, "", "normal", "20", "feasible-later", "1"))
		}
		waitActivePods(t, h, initial...)
		startSchedulerLoop(t, h)

		seenBound := make(map[types.UID]bool)
		for _, pod := range waitBoundCount(t, h, totalGPUs) {
			seenBound[pod.UID] = true
		}

		// Drain the remaining feasible pods as slots are released.
		wantRemaining := feasibleLater - totalGPUs
		boundCount := 0
		start := time.Now()
		ticker := time.NewTicker(60 * time.Millisecond)
		defer ticker.Stop()

		for boundCount < wantRemaining {
			<-ticker.C
			pods, err := h.ListPods(t.Context())
			require.NoError(t, err)
			bound := filterBoundPods(pods.Items)
			for _, pod := range bound {
				if !seenBound[pod.UID] {
					seenBound[pod.UID] = true
					boundCount++
				}
			}
			for k := 0; k < 2 && k < len(bound); k++ {
				h.DeletePod(t, bound[k].Name)
			}
			if time.Since(start) > 20*time.Second {
				t.Fatalf("timed out draining feasible lower-precedence pods (%d/%d bound)", boundCount, wantRemaining)
			}
		}

		assert.Equal(t, wantRemaining, boundCount)
	})
}
