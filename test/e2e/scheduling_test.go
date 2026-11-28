//go:build e2e

package e2e_test

import (
	"testing"

	"github.com/kaschnit/kaschnit-scheduler/apis/scheduling"
	schedulingv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	"github.com/kaschnit/kaschnit-scheduler/internal/testutil/kassert"
	"github.com/kaschnit/kaschnit-scheduler/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestBasicScheduling(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	t.Run("Pods not assigned to a queue schedule normally", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)

		pod := h.CreatePod(t, kubetest.WithDummyContainer(cpuMem("1", "1Gi")))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod.Name)
			require.NoError(c, err, "Failed to get pod")
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Pod assigned to a non-existent queue does not schedule or preempt", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))
		h.CreateNodes(t, 1)

		allocatableByNode := h.GetNodeAllocatable(t)
		require.Len(t, allocatableByNode, 1, "Expected exactly 1 node")

		var nodeAllocatable corev1.ResourceList
		for _, allocatable := range allocatableByNode {
			nodeAllocatable = corev1.ResourceList{
				corev1.ResourceCPU:    allocatable[corev1.ResourceCPU],
				corev1.ResourceMemory: allocatable[corev1.ResourceMemory],
			}
			break
		}

		// With available capacity, a pod in a non-existent queue fails Reserve and stays Pending.
		invalidPod := h.CreatePod(t,
			kubetest.WithQueue("does-not-exist"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))

		h.ScheduleOne(t)
		gotInvalid, err := h.GetPod(t.Context(), invalidPod.Name)
		require.NoError(t, err)
		assert.Empty(t, gotInvalid.Spec.NodeName, "Pod in non-existent queue should not be bound")
		assert.Equal(t, corev1.PodPending, gotInvalid.Status.Phase)

		// Fill the node with a lower-priority unqueued pod, then verify a higher-priority
		// pod in a non-existent queue cannot fall back to vanilla preemption and evict it.
		runningPod := h.CreatePod(t,
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), runningPod.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		invalidPreemptor := h.CreatePod(t,
			kubetest.WithQueue("still-does-not-exist"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), invalidPreemptor.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
			assert.Empty(c, got.Status.NominatedNodeName)
		})

		gotRunning, err := h.GetPod(t.Context(), runningPod.Name)
		require.NoError(t, err)
		kassert.PodRunning(t, gotRunning)
	})

	t.Run("Queue created after pod is pending unblocks and schedules the pod", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)

		pod := h.CreatePod(t,
			kubetest.WithQueue("late-queue"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))

		// First cycle rejects in PreFilter because late-queue does not exist yet.
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Create the queue; Queue/Add event requeues the pending pod.
		h.CreateQueues(t, newQueue("late-queue", cpuMem("4", "8Gi"), schedulingv1.PreemptionSpec{}))

		// Re-run scheduling once the queue event requeues the pod.
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Pod queue label updated from full queue to available queue schedules", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)

		h.CreateQueues(t,
			newQueue("full-queue", cpuMem("1", "2Gi"), schedulingv1.PreemptionSpec{}),
			newQueue("open-queue", cpuMem("4", "8Gi"), schedulingv1.PreemptionSpec{}),
		)

		// Fill full-queue completely.
		blocker := h.CreatePod(t,
			kubetest.WithQueue("full-queue"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), blocker.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		// Second pod in full-queue is rejected by PreFilter quota check.
		pending := h.CreatePod(t,
			kubetest.WithQueue("full-queue"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pending.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Move pending pod to open-queue; TargetPod/UpdatePodLabel requeues it.
		latest, err := h.GetPod(t.Context(), pending.Name)
		require.NoError(t, err)
		latest.Labels[scheduling.LabelKeyQueue] = "open-queue"
		h.UpdatePod(t, latest)

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pending.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Multiple independent queues enforce quotas independently", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)

		h.CreateQueues(t,
			newQueue("queue-a", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}),
			newQueue("queue-b", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}),
		)

		// Exhaust queue-a's quota.
		podA1 := h.CreatePod(t,
			kubetest.WithQueue("queue-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), podA1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		// Another pod in queue-a should be blocked.
		podA2 := h.CreatePod(t,
			kubetest.WithQueue("queue-a"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), podA2.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// A pod in queue-b should still schedule freely.
		podB1 := h.CreatePod(t,
			kubetest.WithQueue("queue-b"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), podB1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})
}
