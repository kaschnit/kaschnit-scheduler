//go:build e2e

package e2e_test

import (
	"testing"

	schedulingv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	"github.com/kaschnit/kaschnit-scheduler/internal/testutil/kassert"
	"github.com/kaschnit/kaschnit-scheduler/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestQuota(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	t.Run("Gate scheduling when quota is full, then schedule once running pod is deleted", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t, newQueue("tenant-a", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}))

		pod1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		pod2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Deleting pod1 frees quota and requeues pod2.
		h.DeletePod(t, pod1.Name)
		kassert.Eventually(t, func(c *assert.CollectT) {
			_, err := h.GetPod(t.Context(), pod1.Name)
			kassert.IsErrNotFound(c, err)
		})

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Gate scheduling when quota is full, then schedule once running pod completes", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t, newQueue("tenant-a", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}))

		pod1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		pod2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Completing pod1 (Succeeded) frees quota and triggers scheduling of pod2.
		latestPod1, err := h.GetPod(t.Context(), pod1.Name)
		require.NoError(t, err)
		latestPod1.Status.Phase = corev1.PodSucceeded
		h.UpdatePodStatus(t, latestPod1)

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Increasing queue quota dynamically unblocks pending pods", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t, newQueue("tenant-a", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}))

		pod1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		pod2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Raise quota max from 2 CPU to 4 CPU -> Queue/Update requeues pod2.
		q, err := h.GetQueue(t.Context(), "tenant-a")
		require.NoError(t, err)
		q.Spec.Quota.Max[corev1.ResourceCPU] = resource.MustParse("4")
		h.UpdateQueue(t, q)

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Decreasing queue quota below current usage leaves running pods intact and blocks new pods", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t, newQueue("tenant-a", cpuMem("4", "8Gi"), schedulingv1.PreemptionSpec{}))

		pod1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		pod2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))

		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got1, err := h.GetPod(t.Context(), pod1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got1)

			got2, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got2)
		})

		// Lower quota max below current usage (4 CPU -> 2 CPU).
		q, err := h.GetQueue(t.Context(), "tenant-a")
		require.NoError(t, err)
		q.Spec.Quota.Max[corev1.ResourceCPU] = resource.MustParse("2")
		h.UpdateQueue(t, q)

		// New pod should be blocked while existing pods remain running.
		pod3 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got3, err := h.GetPod(t.Context(), pod3.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got3)
		})

		got1, err := h.GetPod(t.Context(), pod1.Name)
		require.NoError(t, err)
		kassert.PodRunning(t, got1)

		got2, err := h.GetPod(t.Context(), pod2.Name)
		require.NoError(t, err)
		kassert.PodRunning(t, got2)
	})

	t.Run("Nominated pods count against quota for same/lower priority in same queue only", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreatePriorityClasses(t,
			kubetest.NewPC("low", -1000, false),
			kubetest.NewPC("mid", 0, false),
			kubetest.NewPC("high", 1000, false),
		)
		nodes := h.CreateNodes(t, 1)
		h.CreateQueues(t,
			newQueue("tenant-a", cpuMem("3", "8Gi"), schedulingv1.PreemptionSpec{}),
			newQueue("tenant-b", cpuMem("3", "8Gi"), schedulingv1.PreemptionSpec{}),
		)

		// Run a 1 CPU pod in tenant-a (used = 1 CPU).
		running := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), running.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		// Create a mid-priority 2 CPU pod in tenant-a with a scheduling gate so it stays pending,
		// then nominate it on worker-0 so the scheduler tracks it in NominatedPodsForNode.
		nominated := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")),
			func(p *corev1.Pod) {
				p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "hold-nomination"}}
			},
		)
		latestNom, err := h.GetPod(t.Context(), nominated.Name)
		require.NoError(t, err)
		latestNom.Status.NominatedNodeName = nodes[0].Name
		h.UpdatePodStatus(t, latestNom)

		// Wait until the scheduler's scheduling queue has recorded the nominated pod.
		kassert.Eventually(t, func(c *assert.CollectT) {
			nomPods := h.Scheduler.SchedulingQueue.NominatedPodsForNode(nodes[0].Name)
			assert.Len(c, nomPods, 1)
		})

		// Same-priority (mid) pod in tenant-a requesting 1 CPU sees 1 (running) + 2 (nominated) + 1 = 4 > 3 -> blocked.
		samePrio := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), samePrio.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Higher-priority (high) pod in tenant-a requesting 2 CPU ignores lower-priority nominated pod -> 1 + 2 = 3 <= 3 -> runs.
		higherPrio := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), higherPrio.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		// Lower-priority pod in tenant-b is unaffected by tenant-a's nominated pod -> runs.
		otherQueue := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), otherQueue.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Unconstrained resources do not block scheduling", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		// Quota only constrains CPU, not memory.
		h.CreateQueues(t, newQueue("cpu-only", corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		}, schedulingv1.PreemptionSpec{}))

		pod := h.CreatePod(t,
			kubetest.WithQueue("cpu-only"),
			kubetest.WithDummyContainer(cpuMem("1", "4Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Extended resources are counted and enforced in queue quota", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		nodes := h.CreateNodes(t, 1)

		const gpuRes corev1.ResourceName = "nvidia.com/gpu"
		h.AddNodeResources(t, nodes[0].Name, corev1.ResourceList{
			gpuRes: resource.MustParse("4"),
		})

		h.CreateQueues(t, newQueue("gpu-queue", corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("8"),
			gpuRes:             resource.MustParse("2"),
		}, schedulingv1.PreemptionSpec{}))

		gpuPodReq := func(gpus string) corev1.ResourceList {
			return corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
				gpuRes:                resource.MustParse(gpus),
			}
		}

		pod1 := h.CreatePod(t,
			kubetest.WithQueue("gpu-queue"),
			kubetest.WithDummyContainer(gpuPodReq("2")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		// Node still has 2 GPUs free and queue has 7 CPU free, but GPU quota (2) is exhausted.
		pod2 := h.CreatePod(t,
			kubetest.WithQueue("gpu-queue"),
			kubetest.WithDummyContainer(gpuPodReq("1")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})
	})

	t.Run("Pod-count quota enforces maximum pods", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t, newQueue("pod-limited", corev1.ResourceList{
			corev1.ResourceCPU:  resource.MustParse("10"),
			corev1.ResourcePods: resource.MustParse("2"),
		}, schedulingv1.PreemptionSpec{}))

		pod1 := h.CreatePod(t,
			kubetest.WithQueue("pod-limited"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		pod2 := h.CreatePod(t,
			kubetest.WithQueue("pod-limited"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))

		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got1, err := h.GetPod(t.Context(), pod1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got1)

			got2, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got2)
		})

		// Third pod fits CPU/memory but exceeds pods=2 quota.
		pod3 := h.CreatePod(t,
			kubetest.WithQueue("pod-limited"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got3, err := h.GetPod(t.Context(), pod3.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got3)
		})
	})

	t.Run("Queue.Status.Quota reflects EffectiveMax and Used end-to-end", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)

		allocatableByNode := h.GetNodeAllocatable(t)
		require.Len(t, allocatableByNode, 1)
		var nodeCPU resource.Quantity
		for _, allocatable := range allocatableByNode {
			nodeCPU = allocatable[corev1.ResourceCPU]
			break
		}

		// Max CPU well above node capacity so EffectiveMax is clamped to cluster allocatable.
		h.CreateQueues(t, newQueue("status-queue", cpuMem("1000", "1000Gi"), schedulingv1.PreemptionSpec{}))

		kassert.Eventually(t, func(c *assert.CollectT) {
			q, err := h.GetQueue(t.Context(), "status-queue")
			require.NoError(c, err)
			effCPU := q.Status.Quota.EffectiveMax[corev1.ResourceCPU]
			assert.True(c, effCPU.Equal(nodeCPU), "expected EffectiveMax CPU=%s, got %s", nodeCPU.String(), effCPU.String())
		})

		pod := h.CreatePod(t,
			kubetest.WithQueue("status-queue"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)

		kassert.Eventually(t, func(c *assert.CollectT) {
			q, err := h.GetQueue(t.Context(), "status-queue")
			require.NoError(c, err)
			usedCPU := q.Status.Quota.Used[corev1.ResourceCPU]
			assert.Equal(c, int64(2), usedCPU.Value(), "expected Used CPU=2, got %s", usedCPU.String())
		})

		h.DeletePod(t, pod.Name)
		kassert.Eventually(t, func(c *assert.CollectT) {
			q, err := h.GetQueue(t.Context(), "status-queue")
			require.NoError(c, err)
			usedCPU := q.Status.Quota.Used[corev1.ResourceCPU]
			assert.True(c, usedCPU.IsZero(), "expected Used CPU=0 after delete, got %s", usedCPU.String())
		})
	})
}
