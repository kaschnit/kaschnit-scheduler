//go:build envtest

package quotaawarepreempt_test

import (
	"testing"

	schedulingv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	"github.com/kaschnit/kaschnit-scheduler/internal/testutil/kassert"
	"github.com/kaschnit/kaschnit-scheduler/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TODO: Additional tests to add:
//
// - Basic Scheduling
//   - Handling of pods not assigned to a queue
//   - Handling of pods assigned to an invalid queue
//
// - Quota counting
//   - Gate scheduling until quota freed up
//   - Extended resource interaction
//
// - Preemption
//   - Inter-queue preemption / quota, capacity, both
//   - Multiple victims for one preemptor / intra-queue, inter-queue, both / quota, capacity, both
//   - Interaction with taints/tolerations, node selectors, etc
//   - Various preemption policies allowing/preventing preemption
//   - Extended resources
//   - Preempt pod consuming resource X and Y when only requesting resource X
//   - Preempt pod consuming resource X and Y when requesting resources X and Z
//   - Interaction with PriorityClass.preemptionPolicy
//   - Interaction with pods not assigned to a queue
func TestPlugin(t *testing.T) {
	cluster := kubetest.StartCluster(t)

	t.Run("Preempt one in same queue for capacity", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		_, err := h.PriorityClasses.Create(t.Context(),
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))
		require.NoError(t, err, "Failed to create priority classes")

		_, err = h.Nodes.CreateAndWaitForReady(t.Context(), 1, kubetest.WaitForNodesReadyOpts{})
		require.NoError(t, err, "Failed to create nodes and wait for ready")

		allocatableByNode, err := h.Nodes.GetAllocatableByNode(t.Context())
		require.NoError(t, err, "Failed to get node allocatable resource")
		require.Len(t, allocatableByNode, 1, "Expected exactly 1 node")

		var nodeAllocatable corev1.ResourceList
		for _, allocatable := range allocatableByNode {
			nodeAllocatable = corev1.ResourceList{
				corev1.ResourceCPU:    allocatable[corev1.ResourceCPU],
				corev1.ResourceMemory: allocatable[corev1.ResourceMemory],
			}
			break
		}

		_, err = h.Queues.Create(t.Context(), &schedulingv1.Queue{
			ObjectMeta: metav1.ObjectMeta{Name: "tenant-a"},
			Spec: schedulingv1.QueueSpec{
				Quota: schedulingv1.QuotaSpec{
					Max: corev1.ResourceList{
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
					},
				},
				Preemption: schedulingv1.PreemptionSpec{
					Preempts:    schedulingv1.PreemptionEverything(),
					PreemptedBy: schedulingv1.PreemptionEverything(),
				},
			},
		})
		require.NoError(t, err, "Failed to create queues")

		victimOpts := []kubetest.PodOption{
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable),
		}
		victim, err := h.Pods.Create(t.Context(), victimOpts...)
		require.NoError(t, err)

		// Schedule victim pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err := h.Pods.Get(t.Context(), victim.Name, metav1.GetOptions{})
			require.NoError(c, err, "Failed to get victim pod")
			kassert.PodRunning(c, gotVictim)
		})

		gotVictim, err := h.Pods.Get(t.Context(), victim.Name, metav1.GetOptions{})
		require.NoError(t, err, "Failed to get victim pod")

		preemptor, err := h.Pods.Create(t.Context(),
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}))
		require.NoError(t, err)

		// Perform preemption, resulting in nominated node for preemptor pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.Pods.Get(t.Context(), preemptor.Name, metav1.GetOptions{})
			require.NoError(c, err, "Failed to get preemptor pod")

			// Preemptor pod nominated
			kassert.PodNominatedForNode(c, gotPreemptor, gotVictim.Spec.NodeName)

			// Victim pod deleted
			_, err = h.Pods.Get(t.Context(), victim.Name, metav1.GetOptions{})
			kassert.IsErrNotFound(c, err, "Victim pod should be deleted")
		})

		// Perform scheduling for nominated node
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.Pods.Get(t.Context(), preemptor.Name, metav1.GetOptions{})
			require.NoError(c, err, "Failed to get preemptor pod")
			kassert.PodRunningOnNode(c, gotPreemptor, gotVictim.Spec.NodeName)
		})

		// Create victim again
		victim, err = h.Pods.Create(t.Context(), victimOpts...)
		require.NoError(t, err)

		// It should be unschedulable
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err = h.Pods.Get(t.Context(), victim.Name, metav1.GetOptions{})
			require.NoError(t, err, "Failed to get victim pod")
			kassert.PodUnschedulable(c, gotVictim)
		})
	})

	t.Run("Preempt one in same queue for quota", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		_, err := h.PriorityClasses.Create(t.Context(),
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))
		require.NoError(t, err, "Failed to create priority classes")

		_, err = h.Nodes.CreateAndWaitForReady(t.Context(), 10, kubetest.WaitForNodesReadyOpts{})
		require.NoError(t, err, "Failed to create nodes and wait for ready")

		_, err = h.Queues.Create(t.Context(), &schedulingv1.Queue{
			ObjectMeta: metav1.ObjectMeta{Name: "tenant-a"},
			Spec: schedulingv1.QueueSpec{
				Quota: schedulingv1.QuotaSpec{
					Max: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("3"),
						corev1.ResourceMemory: resource.MustParse("5Gi"),
					},
				},
				Preemption: schedulingv1.PreemptionSpec{
					Preempts:    schedulingv1.PreemptionEverything(),
					PreemptedBy: schedulingv1.PreemptionEverything(),
				},
			},
		})
		require.NoError(t, err, "Failed to create queues")

		victimOpts := []kubetest.PodOption{
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("3"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}),
		}
		victim, err := h.Pods.Create(t.Context(), victimOpts...)
		require.NoError(t, err)

		// Schedule victim pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err := h.Pods.Get(t.Context(), victim.Name, metav1.GetOptions{})
			require.NoError(c, err, "Failed to get victim pod")
			kassert.PodRunning(c, gotVictim)
		})

		gotVictim, err := h.Pods.Get(t.Context(), victim.Name, metav1.GetOptions{})
		require.NoError(t, err, "Failed to get victim pod")

		preemptor, err := h.Pods.Create(t.Context(),
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}))
		require.NoError(t, err)

		// Perform preemption, resulting in nominated node for preemptor pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.Pods.Get(t.Context(), preemptor.Name, metav1.GetOptions{})
			require.NoError(c, err, "Failed to get preemptor pod")

			// Preemptor pod nominated
			kassert.PodNominatedForNode(c, gotPreemptor, gotVictim.Spec.NodeName)

			// Victim pod deleted
			_, err = h.Pods.Get(t.Context(), victim.Name, metav1.GetOptions{})
			kassert.IsErrNotFound(c, err, "Victim pod should be deleted")
		})

		// Perform scheduling for nominated node
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.Pods.Get(t.Context(), preemptor.Name, metav1.GetOptions{})
			require.NoError(c, err, "Failed to get preemptor pod")
			kassert.PodRunningOnNode(c, gotPreemptor, gotVictim.Spec.NodeName)
		})

		// Create victim again
		victim, err = h.Pods.Create(t.Context(), victimOpts...)
		require.NoError(t, err)

		// It should be unschedulable
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictim, err := h.Pods.Get(t.Context(), victim.Name, metav1.GetOptions{})
			require.NoError(t, err, "Failed to get victim pod")
			kassert.PodUnschedulable(c, gotVictim)
		})
	})

	t.Run("Preempt multiple in same queue for quota", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		_, err := h.PriorityClasses.Create(t.Context(),
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))
		require.NoError(t, err, "Failed to create priority classes")

		_, err = h.Nodes.CreateAndWaitForReady(t.Context(), 1, kubetest.WaitForNodesReadyOpts{})
		require.NoError(t, err, "Failed to create nodes and wait for ready")

		_, err = h.Queues.Create(t.Context(), &schedulingv1.Queue{
			ObjectMeta: metav1.ObjectMeta{Name: "tenant-a"},
			Spec: schedulingv1.QueueSpec{
				Quota: schedulingv1.QuotaSpec{
					Max: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("5Gi"),
					},
				},
				Preemption: schedulingv1.PreemptionSpec{
					Preempts:    schedulingv1.PreemptionEverything(),
					PreemptedBy: schedulingv1.PreemptionEverything(),
				},
			},
		})
		require.NoError(t, err, "Failed to create queues")

		createVictim := func(req corev1.ResourceList) *corev1.Pod {
			t.Helper()

			victim, err := h.Pods.Create(t.Context(),
				kubetest.WithQueue("tenant-a"),
				kubetest.WithPriorityClass("low"),
				kubetest.WithDummyContainer(req))
			require.NoError(t, err)

			return victim
		}

		// Combined the three victims take up entire quota.
		victims := [3]*corev1.Pod{
			createVictim(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}),
			createVictim(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}),
			createVictim(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}),
		}

		// Schedule victim pods
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictims, err := h.Pods.List(t.Context(), metav1.ListOptions{})
			require.NoError(c, err, "Failed to list pods")
			assert.Lenf(t, gotVictims.Items, len(victims), "Expected %d pods", len(victims))
			for _, gotVictim := range gotVictims.Items {
				require.NoError(c, err, "Failed to get pod")
				kassert.PodRunning(c, &gotVictim)
			}
		})

		gotVictims, err := h.Pods.List(t.Context(), metav1.ListOptions{})
		require.NoError(t, err, "Failed to list pods")
		assert.Lenf(t, gotVictims.Items, len(victims), "Expected %d pods", len(victims))

		preemptor, err := h.Pods.Create(t.Context(),
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("3"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}))
		require.NoError(t, err)

		// Perform preemption, resulting in nominated node for preemptor pod
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.Pods.Get(t.Context(), preemptor.Name, metav1.GetOptions{})
			require.NoError(c, err, "Failed to get preemptor pod")

			// Preemptor pod nominated for one of the victims' nodes.
			// Assumption is that all victims are on same node.
			// This is currently a limitation of the preemption algorithm.
			kassert.PodNominatedForNode(c, gotPreemptor, gotVictims.Items[0].Spec.NodeName)

			// Exactly two victim pods had to be chosen to make room for preemptor.
			// It's not important which two, choice is arbitrary.
			// That leaves 1 preemptor pod and 1 victim pod.
			remainingPods, err := h.Pods.List(t.Context(), metav1.ListOptions{})
			require.NoError(c, err, "Failed to list pods")
			assert.Len(c, remainingPods.Items, 2)
			kassert.PodInPodListByUID(c, gotPreemptor, remainingPods)
		})

		// Perform scheduling for nominated node
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.Pods.Get(t.Context(), preemptor.Name, metav1.GetOptions{})
			require.NoError(c, err, "Failed to get preemptor pod")
			kassert.PodRunningOnNode(c, gotPreemptor, gotVictims.Items[0].Spec.NodeName)
		})

		// Ensure two remaining pods, one preemptor and one victim.
		// Both now running.
		remainingPods, err := h.Pods.List(t.Context(), metav1.ListOptions{})
		require.NoError(t, err, "Failed to list pods")
		assert.Len(t, remainingPods.Items, 2)
		kassert.PodInPodListByUID(t, preemptor, remainingPods)
		kassert.PodListAllRunning(t, remainingPods)
	})
}
