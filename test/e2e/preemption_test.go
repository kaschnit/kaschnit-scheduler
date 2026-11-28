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

// TODO: Additional e2e test suites and cases to add:
//
// - Suite: Quota Accounting & Status (quota_test.go)
//   - Gate scheduling when queue quota is full, then schedule once a running pod is deleted
//   - Gate scheduling when queue quota is full, then schedule once a running pod completes (Succeeded/Failed)
//   - Queue quota increased dynamically via spec.quota.max unblocks pending pods
//   - Queue quota decreased below current usage leaves running pods intact and blocks new pods
//   - Nominated pods count against quota for same- or lower-priority pods in the same queue,
//     but do not block higher-priority pods in the same queue or pods in other queues
//   - Unconstrained resources (e.g. quota only caps CPU, not memory) do not block scheduling
//   - Extended resources (e.g. nvidia.com/gpu) counted and enforced in queue quota
//   - Pod-count quota (`pods` resource) enforcement
//
// - Suite: Queue Status Controller (status_test.go)
//   - Queue.Status.Quota.Used reflects bound pods as they are scheduled, complete (Succeeded/Failed), or are deleted
//   - Queue.Status.Quota.EffectiveMax reflects min(cluster allocatable, spec.quota.max) as nodes are added/removed or spec.quota.max changes
//   - Status patches do not bump metadata.generation or trigger self-reconcile loops
//   - Leader election handoff: two StatusController instances sharing a Lease — only the leader patches status,
//     and the standby takes over cleanly when the leader context is cancelled
//
// - Suite: Enqueue / Requeue Behavior (events_test.go or within quota/scheduling suites)
//   - Unschedulable pod is requeued when another pod in the same queue terminates/deletes
//   - Unschedulable pod is requeued when a nominated pod in the same queue is deleted
//   - Unschedulable pod is requeued when its own queue label or resource requests change
//   - Unschedulable pod is requeued when its Queue spec changes, and is not needlessly churned by status updates
//
// - Suite: Preemption (preemption_test.go)
//   - Inter-queue preemption:
//     - For node capacity (preemptor fits in its own quota, preempts lower-priority pod in another queue)
//     - Does NOT preempt another queue when preemptor is over its own quota (freeing another queue won't free own quota)
//     - Combined capacity + quota (preempts own-queue pod for quota and/or other-queue pod for capacity on same node)
//   - Multiple victims for one preemptor:
//     - Intra-queue, inter-queue, and mixed victims; reprieval keeps highest-priority unnecessary victims
//     - Multiple victims needed for node capacity vs quota vs both
//   - Preemption rules (spec.preemption.preempts & preemptedBy):
//     - Both egress (Preempts FromPods/ToPods) and ingress (PreemptedBy FromPods/ToPods) must match
//     - Asymmetric rules: preemptor allows preempting victim, but victim queue's PreemptedBy denies (no preemption)
//     - Asymmetric rules: victim allows being preempted, but preemptor queue's Preempts denies (no preemption)
//     - Label-scoped FromPods/ToPods selectors (only matching subset of pods can preempt / be preempted)
//     - Dynamic update of Queue spec.preemption rules takes effect for subsequent scheduling cycles
//   - Priority & PriorityClass interaction:
//     - Same- or higher-priority pods are never preempted even when rules match
//     - PriorityClass.preemptionPolicy=Never prevents preemption even when queue rules allow it
//   - Vanilla (unqueued) preemption isolation:
//     - Unqueued high-priority pod can preempt unqueued lower-priority pod for capacity
//     - Unqueued pod cannot preempt queued pod
//     - Queued pod cannot preempt unqueued pod
//   - PodDisruptionBudget (PDB) interaction:
//     - Prefers non-PDB-violating victims over PDB-violating victims during reprieval
//     - Still preempts PDB-violating victim if required and no non-violating candidate exists
//   - Terminating victims & nomination stability:
//     - Pod with nominated node waits for terminating lower-priority victim in same queue instead of double-preempting
//     - Pod with nominated node still over quota does not wait solely for a terminating pod in a different queue
//     - Pod re-preempts on a different node if its nominated node becomes UnschedulableAndUnresolvable (e.g. cordoned)
//   - Node constraints & filters:
//     - Interaction with taints/tolerations, node selectors, and node/pod affinity (only considers feasible nodes)
//   - Multi-dimensional & extended resources:
//     - Extended resources (e.g. GPU) preemption for capacity and quota
//     - Preempt pod consuming resources X and Y when preemptor only requests X
//     - Preempt pod consuming resources X and Y when preemptor requests X and Z (only succeeds if Z fits too)
func TestPreemption(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartCluster(t)

	t.Run("Preempt one in same queue for capacity", func(t *testing.T) {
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

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}

		h.CreateQueues(t, newQueue("tenant-a", corev1.ResourceList{
			corev1.ResourceCPU: func() resource.Quantity {
				// Ensure quota is well above capacity
				quotaCpu := nodeAllocatable.Cpu().DeepCopy()
				quotaCpu.Add(*nodeAllocatable.Cpu())
				quotaCpu.Add(*nodeAllocatable.Cpu())
				quotaCpu.Add(*nodeAllocatable.Cpu())
				return quotaCpu
			}(),
			corev1.ResourceMemory: func() resource.Quantity {
				// Ensure quota is well above capacity
				quotaMem := nodeAllocatable.Memory().DeepCopy()
				quotaMem.Add(*nodeAllocatable.Memory())
				quotaMem.Add(*nodeAllocatable.Memory())
				quotaMem.Add(*nodeAllocatable.Memory())
				return quotaMem
			}(),
		}, preemptAll))

		victimOpts := []kubetest.PodOption{
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable),
		}
		victim := h.CreatePod(t, victimOpts...)

		// Schedule victim pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err := h.GetPod(t.Context(), victim.Name)
			require.NoError(c, err, "Failed to get victim pod")
			kassert.PodRunning(c, gotVictim)
		})

		gotVictim, err := h.GetPod(t.Context(), victim.Name)
		require.NoError(t, err, "Failed to get victim pod")

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}))

		// Perform preemption, resulting in nominated node for preemptor pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err, "Failed to get preemptor pod")

			// Preemptor pod nominated
			kassert.PodNominatedForNode(c, gotPreemptor, gotVictim.Spec.NodeName)

			// Victim pod deleted
			_, err = h.GetPod(t.Context(), victim.Name)
			kassert.IsErrNotFound(c, err, "Victim pod should be deleted")
		})

		// Perform scheduling for nominated node
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err, "Failed to get preemptor pod")
			kassert.PodRunningOnNode(c, gotPreemptor, gotVictim.Spec.NodeName)
		})

		// Create victim again
		victim = h.CreatePod(t, victimOpts...)

		// It should be unschedulable
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err := h.GetPod(t.Context(), victim.Name)
			require.NoError(c, err, "Failed to get victim pod")
			kassert.PodUnschedulable(c, gotVictim)
		})
	})

	t.Run("Preempt one in same queue for quota", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 10)

		h.CreateQueues(t, newQueue("tenant-a", cpuMem("3", "5Gi"), schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}))

		victimOpts := []kubetest.PodOption{
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(cpuMem("3", "1Gi")),
		}
		victim := h.CreatePod(t, victimOpts...)

		// Schedule victim pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err := h.GetPod(t.Context(), victim.Name)
			require.NoError(c, err, "Failed to get victim pod")
			kassert.PodRunning(c, gotVictim)
		})

		gotVictim, err := h.GetPod(t.Context(), victim.Name)
		require.NoError(t, err, "Failed to get victim pod")

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}))

		// Perform preemption, resulting in nominated node for preemptor pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err, "Failed to get preemptor pod")

			// Preemptor pod nominated
			kassert.PodNominatedForNode(c, gotPreemptor, gotVictim.Spec.NodeName)

			// Victim pod deleted
			_, err = h.GetPod(t.Context(), victim.Name)
			kassert.IsErrNotFound(c, err, "Victim pod should be deleted")
		})

		// Perform scheduling for nominated node
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err, "Failed to get preemptor pod")
			kassert.PodRunningOnNode(c, gotPreemptor, gotVictim.Spec.NodeName)
		})

		// Create victim again
		victim = h.CreatePod(t, victimOpts...)

		// It should be unschedulable
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err := h.GetPod(t.Context(), victim.Name)
			require.NoError(t, err, "Failed to get victim pod")
			kassert.PodUnschedulable(c, gotVictim)
		})
	})

	t.Run("Preempt multiple in same queue for quota", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)

		h.CreateQueues(t, newQueue("tenant-a", cpuMem("4", "5Gi"), schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}))

		createVictim := func(req corev1.ResourceList) *corev1.Pod {
			t.Helper()

			return h.CreatePod(t,
				kubetest.WithQueue("tenant-a"),
				kubetest.WithPriorityClass("low"),
				kubetest.WithDummyContainer(req))
		}

		// Combined the three victims take up entire quota.
		victims := []*corev1.Pod{
			createVictim(cpuMem("2", "1Gi")),
			createVictim(cpuMem("1", "1Gi")),
			createVictim(cpuMem("1", "1Gi")),
		}

		// Schedule victim pods
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictims, err := h.ListPods(t.Context())
			require.NoError(c, err, "Failed to list pods")
			assert.Lenf(t, gotVictims.Items, len(victims), "Expected %d pods", len(victims))
			for _, gotVictim := range gotVictims.Items {
				kassert.PodRunning(c, &gotVictim)
			}
		})

		gotVictims, err := h.ListPods(t.Context())
		require.NoError(t, err, "Failed to list pods")
		assert.Lenf(t, gotVictims.Items, len(victims), "Expected %d pods", len(victims))

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("3"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}))

		// Perform preemption, resulting in nominated node for preemptor pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err, "Failed to get preemptor pod")

			// Preemptor pod nominated for one of the victims' nodes.
			// Assumption is that all victims are on same node.
			// This is currently a limitation of the preemption algorithm.
			kassert.PodNominatedForNode(c, gotPreemptor, gotVictims.Items[0].Spec.NodeName)

			// Exactly two victim pods had to be chosen to make room for preemptor.
			// It's not important which two, choice is arbitrary.
			// That leaves 1 preemptor pod and 1 victim pod.
			remainingPods, err := h.ListPods(t.Context())
			require.NoError(c, err, "Failed to list pods")
			assert.Len(c, remainingPods.Items, 2)
			kassert.PodInPodListByUID(c, gotPreemptor, remainingPods)
		})

		// Perform scheduling for nominated node
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err, "Failed to get preemptor pod")
			kassert.PodRunningOnNode(c, gotPreemptor, gotVictims.Items[0].Spec.NodeName)
		})

		// Ensure two remaining pods, one preemptor and one victim.
		// Both now running.
		remainingPods, err := h.ListPods(t.Context())
		require.NoError(t, err, "Failed to list pods")
		assert.Len(t, remainingPods.Items, 2)
		kassert.PodInPodListByUID(t, preemptor, remainingPods)
		kassert.PodListAllRunning(t, remainingPods)
	})
}
