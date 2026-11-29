//go:build e2e

package e2e_test

import (
	"testing"

	schedulingv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	"github.com/kaschnit/qsched/internal/testutil/kassert"
	"github.com/kaschnit/qsched/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// TODO: Additional e2e test suites and cases to add:
//
// - Suite: Preemption (preemption_test.go)
//   - Inter-queue preemption:
//   - For node capacity (preemptor fits in its own quota, preempts lower-priority pod in another queue)
//   - Does NOT preempt another queue when preemptor is over its own quota (freeing another queue won't free own quota)
//   - Combined capacity + quota (preempts own-queue pod for quota and/or other-queue pod for capacity on same node)
//   - Multiple victims for one preemptor:
//   - Intra-queue, inter-queue, and mixed victims; reprieval keeps highest-priority unnecessary victims
//   - Multiple victims needed for node capacity vs quota vs both
//   - Preemption rules (spec.preemption.preempts & preemptedBy):
//   - Both egress (Preempts FromPods/ToPods) and ingress (PreemptedBy FromPods/ToPods) must match
//   - Asymmetric rules: preemptor allows preempting victim, but victim queue's PreemptedBy denies (no preemption)
//   - Asymmetric rules: victim allows being preempted, but preemptor queue's Preempts denies (no preemption)
//   - Label-scoped FromPods/ToPods selectors (only matching subset of pods can preempt / be preempted)
//   - Dynamic update of Queue spec.preemption rules takes effect for subsequent scheduling cycles
//   - Priority & PriorityClass interaction:
//   - Same- or higher-priority pods are never preempted even when rules match
//   - PriorityClass.preemptionPolicy=Never prevents preemption even when queue rules allow it
//   - Vanilla (unqueued) preemption isolation:
//   - Unqueued high-priority pod can preempt unqueued lower-priority pod for capacity
//   - Unqueued pod cannot preempt queued pod
//   - Queued pod cannot preempt unqueued pod
//   - PodDisruptionBudget (PDB) interaction:
//   - Prefers non-PDB-violating victims over PDB-violating victims during reprieval
//   - Still preempts PDB-violating victim if required and no non-violating candidate exists
//   - Terminating victims & nomination stability:
//   - Pod with nominated node waits for terminating lower-priority victim in same queue instead of double-preempting
//   - Pod with nominated node still over quota does not wait solely for a terminating pod in a different queue
//   - Pod re-preempts on a different node if its nominated node becomes UnschedulableAndUnresolvable (e.g. cordoned)
//   - Node constraints & filters:
//   - Interaction with taints/tolerations, node selectors, and node/pod affinity (only considers feasible nodes)
//   - Multi-dimensional & extended resources:
//   - Extended resources (e.g. GPU) preemption for capacity and quota
//   - Preempt pod consuming resources X and Y when preemptor only requests X
//   - Preempt pod consuming resources X and Y when preemptor requests X and Z (only succeeds if Z fits too)
func TestPreemption(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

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

	t.Run("Inter-queue preemption respects guaranteed quota floor", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("mid", 0, true),
			kubetest.NewPC("low", -1000, true))

		nodes := h.CreateNodes(t, 1)
		require.Len(t, nodes, 1, "Expected exactly 1 node created")

		allocatableByNode := h.GetNodeAllocatable(t)
		require.Len(t, allocatableByNode, 1, "Expected exactly 1 node found")
		require.Contains(t, allocatableByNode, nodes[0].Name)

		nodeAllocatable := corev1.ResourceList{
			corev1.ResourceCPU:    allocatableByNode[nodes[0].Name][corev1.ResourceCPU],
			corev1.ResourceMemory: allocatableByNode[nodes[0].Name][corev1.ResourceMemory],
		}

		// Split node capacity into 3 equal slices so 3 pods fill the node.
		// Note: nodeAllocatable may have a small remainder from integer division,
		// which is smaller than one slice so a 4th slice-sized pod will not fit.
		sliceCPU := resource.NewMilliQuantity(nodeAllocatable.Cpu().MilliValue()/3, resource.DecimalSI)
		sliceMem := resource.NewQuantity(nodeAllocatable.Memory().Value()/3, resource.BinarySI)
		oneSlice := corev1.ResourceList{
			corev1.ResourceCPU:    *sliceCPU,
			corev1.ResourceMemory: *sliceMem,
		}
		twoSlices := corev1.ResourceList{
			corev1.ResourceCPU:    *resource.NewMilliQuantity(sliceCPU.MilliValue()*2, resource.DecimalSI),
			corev1.ResourceMemory: *resource.NewQuantity(sliceMem.Value()*2, resource.BinarySI),
		}

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}

		tenantA := newQueue("tenant-a", nodeAllocatable, preemptAll)
		tenantB := &schedulingv1.Queue{
			Name: "tenant-b",
			Spec: schedulingv1.QueueSpec{
				Quota: schedulingv1.QuotaSpec{
					Max:        nodeAllocatable,
					Guaranteed: twoSlices,
				},
				Preemption: preemptAll,
			},
		}
		h.CreateQueues(t, tenantA, tenantB)

		// Fill the node with 3 pods in tenant-b (total = 3 slices > 2 slices guaranteed).
		vLow := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(oneSlice))
		vMid1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(oneSlice))
		vMid2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(oneSlice))

		h.ScheduleOne(t)
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			pods, err := h.ListPods(t.Context())
			require.NoError(c, err)
			assert.Len(c, pods.Items, 3)
			kassert.PodListAllRunning(c, pods)
		})

		gotVMid1, err := h.GetPod(t.Context(), vMid1.Name)
		require.NoError(t, err)
		kassert.PodRunningOnNode(t, gotVMid1, nodes[0].Name)
		nodeName := gotVMid1.Spec.NodeName

		// A tenant-a pod needing 2 slices cannot fit because tenant-b can only lose 1 slice
		// before hitting its 2-slice guarantee.
		bigPreemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(twoSlices))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotBig, err := h.GetPod(t.Context(), bigPreemptor.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, gotBig)
		})

		// Delete bigPreemptor so it doesn't interfere with the next scheduling cycle.
		h.DeletePod(t, bigPreemptor.Name)
		kassert.Eventually(t, func(c *assert.CollectT) {
			_, err := h.GetPod(t.Context(), bigPreemptor.Name)
			kassert.IsErrNotFound(c, err)
		})

		// A tenant-a pod needing 1 slice succeeds by preempting only the lowest-priority
		// pod (vLow), leaving vMid1 and vMid2 running at tenant-b's 2-slice guarantee.
		smallPreemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(oneSlice))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotSmall, err := h.GetPod(t.Context(), smallPreemptor.Name)
			require.NoError(c, err)
			kassert.PodNominatedForNode(c, gotSmall, nodeName)

			_, err = h.GetPod(t.Context(), vLow.Name)
			kassert.IsErrNotFound(c, err, "lowest-priority victim should be preempted")
		})

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotSmall, err := h.GetPod(t.Context(), smallPreemptor.Name)
			require.NoError(c, err)
			kassert.PodRunningOnNode(c, gotSmall, nodeName)

			gotMid1, err := h.GetPod(t.Context(), vMid1.Name)
			require.NoError(c, err)
			kassert.PodRunningOnNode(c, gotMid1, nodeName)

			gotMid2, err := h.GetPod(t.Context(), vMid2.Name)
			require.NoError(c, err)
			kassert.PodRunningOnNode(c, gotMid2, nodeName)
		})
	})

	t.Run("Inter-queue preemption allows preempting  a pod that straddles the guarantee boundary", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		nodes := h.CreateNodes(t, 1)
		require.Len(t, nodes, 1, "Expected exactly 1 node created")

		allocatableByNode := h.GetNodeAllocatable(t)
		require.Len(t, allocatableByNode, 1, "Expected exactly 1 node")
		require.Contains(t, allocatableByNode, nodes[0].Name)

		nodeAllocatable := corev1.ResourceList{
			corev1.ResourceCPU:    allocatableByNode[nodes[0].Name][corev1.ResourceCPU],
			corev1.ResourceMemory: allocatableByNode[nodes[0].Name][corev1.ResourceMemory],
		}

		// Guarantee is 3/4 of node capacity; a single pod taking 4/4 exceeds the guarantee
		// and should still be preemptable even though removing it drops usage to 0 (< 3/4).
		threeQuarters := corev1.ResourceList{
			corev1.ResourceCPU:    *resource.NewMilliQuantity((nodeAllocatable.Cpu().MilliValue()*3)/4, resource.DecimalSI),
			corev1.ResourceMemory: *resource.NewQuantity((nodeAllocatable.Memory().Value()*3)/4, resource.BinarySI),
		}

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}

		tenantA := newQueue("tenant-a", nodeAllocatable, preemptAll)
		tenantB := &schedulingv1.Queue{
			Name: "tenant-b",
			Spec: schedulingv1.QueueSpec{
				Quota: schedulingv1.QuotaSpec{
					Max:        nodeAllocatable,
					Guaranteed: threeQuarters,
				},
				Preemption: preemptAll,
			},
		}
		h.CreateQueues(t, tenantA, tenantB)

		bigVictim := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err := h.GetPod(t.Context(), bigVictim.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, gotVictim)
		})

		gotVictim, err := h.GetPod(t.Context(), bigVictim.Name)
		require.NoError(t, err)
		nodeName := gotVictim.Spec.NodeName

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err)
			kassert.PodNominatedForNode(c, gotPreemptor, nodeName)

			_, err = h.GetPod(t.Context(), bigVictim.Name)
			kassert.IsErrNotFound(c, err, "oversized victim pod should be preempted")
		})

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err)
			kassert.PodRunningOnNode(c, gotPreemptor, nodeName)
		})
	})
}
