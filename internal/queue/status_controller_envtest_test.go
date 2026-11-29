//go:build envtest

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/kaschnit/qsched/apis/scheduling"
	schedv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	schedclients "github.com/kaschnit/qsched/client/clientset/scheduling"
	schedinformers "github.com/kaschnit/qsched/client/informers/externalversions"
	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/queue"
	"github.com/kaschnit/qsched/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
)

func createNodeWithAllocatable(
	t *testing.T,
	ctx context.Context,
	k8sClient kubernetes.Interface,
	name string,
	allocatable corev1.ResourceList,
) *corev1.Node {
	t.Helper()

	node, err := k8sClient.CoreV1().Nodes().Create(ctx, &corev1.Node{
		Name: name,
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	node.Status.Capacity = allocatable
	node.Status.Allocatable = allocatable
	node, err = k8sClient.CoreV1().Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)

	return node
}

func TestStatusController_EnvTest(t *testing.T) {
	cluster := kubetest.StartEnvTestCluster(t)

	k8sClient, err := kubernetes.NewForConfig(cluster.RESTConfig())
	require.NoError(t, err)

	schedClient, err := schedclients.NewForConfig(cluster.RESTConfig())
	require.NoError(t, err)

	t.Run("reconciles Used, EffectiveMax, and keeps generation stable across pod/node/spec changes", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		nsName := "status-test-" + string(uuid.NewUUID())
		_, err := k8sClient.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{Name: nsName}, metav1.CreateOptions{})
		require.NoError(t, err)

		infFactory := informers.NewSharedInformerFactory(k8sClient, 0)
		schedInfFactory := schedinformers.NewSharedInformerFactory(schedClient, 0)
		t.Cleanup(func() {
			cancel()
			infFactory.Shutdown()
			schedInfFactory.Shutdown()

			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cleanupCancel()
			_ = k8sClient.CoreV1().Pods(nsName).DeleteCollection(cleanupCtx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = schedClient.SchedulingV1().Queues().DeleteCollection(cleanupCtx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().Nodes().DeleteCollection(cleanupCtx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().Namespaces().Delete(cleanupCtx, nsName, metav1.DeleteOptions{})
		})

		sc, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{CoalesceWindow: 50 * time.Millisecond},
			infFactory,
			schedInfFactory,
			schedClient.SchedulingV1().Queues(),
			k8sClient.CoordinationV1(),
		)
		require.NoError(t, err)
		go sc.Run(ctx)

		// Create 1 node with 4 CPU, 8Gi memory.
		node1 := createNodeWithAllocatable(t, ctx, k8sClient, "node-1", corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("8Gi"),
		})

		// Create Queue with max 10 CPU, 6Gi memory and guaranteed 6 CPU (memory omitted) ->
		// EffectiveMax = min(cluster, max) = 4 CPU, 6Gi; EffectiveGuaranteed = 4 CPU, 0 memory.
		createdQ, err := schedClient.SchedulingV1().Queues().Create(ctx, &schedv1.Queue{
			Name: "tenant-a",
			Spec: schedv1.QueueSpec{
				Quota: schedv1.QuotaSpec{
					Max: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("10"),
						corev1.ResourceMemory: resource.MustParse("6Gi"),
					},
					Guaranteed: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("6"),
					},
				},
			},
		}, metav1.CreateOptions{})
		require.NoError(t, err)
		initialGen := createdQ.Generation

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := schedClient.SchedulingV1().Queues().Get(ctx, "tenant-a", metav1.GetOptions{})
			require.NoError(c, err)
			assert.True(c, alloc.FromResourceList(got.Status.Quota.EffectiveMax).Equal(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("6Gi"),
			})), "got EffectiveMax=%v", got.Status.Quota.EffectiveMax)
			assert.True(c, alloc.FromResourceList(got.Status.Quota.EffectiveGuaranteed).Equal(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("0"),
			})), "got EffectiveGuaranteed=%v", got.Status.Quota.EffectiveGuaranteed)
			assert.Equal(c, initialGen, got.Generation, "status patch must not bump metadata.generation")
		}, 5*time.Second, 50*time.Millisecond)

		// Bind a pod (2 CPU, 1Gi) to node-1 -> Used should become 2 CPU, 1Gi, 1 pod.
		pod, err := k8sClient.CoreV1().Pods(nsName).Create(ctx, &corev1.Pod{
			Name:      "work-1",
			Namespace: nsName,
			Labels:    map[string]string{scheduling.LabelKeyQueue: "tenant-a"},
			Spec: corev1.PodSpec{
				NodeName: node1.Name,
				Containers: []corev1.Container{{
					Name:  "c",
					Image: "busybox",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				}},
			},
		}, metav1.CreateOptions{})
		require.NoError(t, err)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := schedClient.SchedulingV1().Queues().Get(ctx, "tenant-a", metav1.GetOptions{})
			require.NoError(c, err)
			used := got.Status.Quota.Used
			cpuQty := used[corev1.ResourceCPU]
			memQty := used[corev1.ResourceMemory]
			assert.Equal(c, int64(2), cpuQty.Value())
			assert.True(c, memQty.Equal(resource.MustParse("1Gi")))
			assert.Equal(c, initialGen, got.Generation)
		}, 5*time.Second, 50*time.Millisecond)

		// Transition pod to Succeeded -> Used should drop back to 0.
		pod.Status.Phase = corev1.PodSucceeded
		_, err = k8sClient.CoreV1().Pods(nsName).UpdateStatus(ctx, pod, metav1.UpdateOptions{})
		require.NoError(t, err)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := schedClient.SchedulingV1().Queues().Get(ctx, "tenant-a", metav1.GetOptions{})
			require.NoError(c, err)
			cpuQty := got.Status.Quota.Used[corev1.ResourceCPU]
			assert.True(c, cpuQty.IsZero(), "expected 0 CPU used after pod Succeeded, got %s", cpuQty.String())
		}, 5*time.Second, 50*time.Millisecond)

		// Add a second node (4 CPU, 8Gi) -> cluster total becomes 8 CPU, 16Gi -> EffectiveMax becomes 8 CPU, 6Gi.
		createNodeWithAllocatable(t, ctx, k8sClient, "node-2", corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("8Gi"),
		})

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := schedClient.SchedulingV1().Queues().Get(ctx, "tenant-a", metav1.GetOptions{})
			require.NoError(c, err)
			assert.True(c, alloc.FromResourceList(got.Status.Quota.EffectiveMax).Equal(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("8"),
				corev1.ResourceMemory: resource.MustParse("6Gi"),
			})), "got EffectiveMax=%v", got.Status.Quota.EffectiveMax)
			assert.True(c, alloc.FromResourceList(got.Status.Quota.EffectiveGuaranteed).Equal(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("6"),
				corev1.ResourceMemory: resource.MustParse("0"),
			})), "got EffectiveGuaranteed=%v", got.Status.Quota.EffectiveGuaranteed)
		}, 5*time.Second, 50*time.Millisecond)

		// Update Queue.Spec.Quota.Max to 5 CPU, 4Gi -> Generation increments and EffectiveMax becomes 5 CPU, 4Gi
		// (clamping EffectiveGuaranteed down to 5 CPU).
		latestQ, err := schedClient.SchedulingV1().Queues().Get(ctx, "tenant-a", metav1.GetOptions{})
		require.NoError(t, err)
		latestQ.Spec.Quota.Max[corev1.ResourceCPU] = resource.MustParse("5")
		latestQ.Spec.Quota.Max[corev1.ResourceMemory] = resource.MustParse("4Gi")
		_, err = schedClient.SchedulingV1().Queues().Update(ctx, latestQ, metav1.UpdateOptions{})
		require.NoError(t, err)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := schedClient.SchedulingV1().Queues().Get(ctx, "tenant-a", metav1.GetOptions{})
			require.NoError(c, err)
			assert.Greater(c, got.Generation, initialGen)
			assert.True(c, alloc.FromResourceList(got.Status.Quota.EffectiveMax).Equal(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("5"),
				corev1.ResourceMemory: resource.MustParse("4Gi"),
			})), "got EffectiveMax=%v", got.Status.Quota.EffectiveMax)
			assert.True(c, alloc.FromResourceList(got.Status.Quota.EffectiveGuaranteed).Equal(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("5"),
				corev1.ResourceMemory: resource.MustParse("0"),
			})), "got EffectiveGuaranteed=%v", got.Status.Quota.EffectiveGuaranteed)
		}, 5*time.Second, 50*time.Millisecond)
	})

	t.Run("leader election hands off cleanly from leader to standby", func(t *testing.T) {
		baseCtx := t.Context()

		nsName := "le-test-" + string(uuid.NewUUID())
		_, err := k8sClient.CoreV1().Namespaces().Create(baseCtx, &corev1.Namespace{Name: nsName}, metav1.CreateOptions{})
		require.NoError(t, err)

		leaderCtx, cancelLeader := context.WithCancel(baseCtx)
		standbyCtx, cancelStandby := context.WithCancel(baseCtx)

		inf1 := informers.NewSharedInformerFactory(k8sClient, 0)
		schedInf1 := schedinformers.NewSharedInformerFactory(schedClient, 0)
		inf2 := informers.NewSharedInformerFactory(k8sClient, 0)
		schedInf2 := schedinformers.NewSharedInformerFactory(schedClient, 0)

		t.Cleanup(func() {
			cancelLeader()
			cancelStandby()
			inf1.Shutdown()
			schedInf1.Shutdown()
			inf2.Shutdown()
			schedInf2.Shutdown()

			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cleanupCancel()
			_ = schedClient.SchedulingV1().Queues().DeleteCollection(cleanupCtx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().Nodes().DeleteCollection(cleanupCtx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().Namespaces().Delete(cleanupCtx, nsName, metav1.DeleteOptions{})
		})

		leCfg := queue.StatusControllerConfig{
			CoalesceWindow: 50 * time.Millisecond,
			LeaderElection: queue.StatusLeaderElectionConfig{
				Enabled:        true,
				LeaseName:      "status-controller-lease",
				LeaseNamespace: nsName,
				LeaseDuration:  3 * time.Second,
				RenewDeadline:  2 * time.Second,
				RetryPeriod:    300 * time.Millisecond,
			},
		}

		// Start first controller and wait for it to acquire the Lease.
		sc1, err := queue.NewStatusController(
			leaderCtx,
			leCfg,
			inf1,
			schedInf1,
			schedClient.SchedulingV1().Queues(),
			k8sClient.CoordinationV1(),
		)
		require.NoError(t, err)
		go sc1.Run(leaderCtx)

		var firstHolder string
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			lease, err := k8sClient.CoordinationV1().Leases(nsName).Get(baseCtx, leCfg.LeaderElection.LeaseName, metav1.GetOptions{})
			require.NoError(c, err)
			require.NotNil(c, lease.Spec.HolderIdentity)
			assert.NotEmpty(c, *lease.Spec.HolderIdentity)
			firstHolder = *lease.Spec.HolderIdentity
		}, 5*time.Second, 50*time.Millisecond)

		// Start second controller (standby) competing for the same Lease.
		sc2, err := queue.NewStatusController(
			standbyCtx,
			leCfg,
			inf2,
			schedInf2,
			schedClient.SchedulingV1().Queues(),
			k8sClient.CoordinationV1(),
		)
		require.NoError(t, err)
		go sc2.Run(standbyCtx)

		createNodeWithAllocatable(t, baseCtx, k8sClient, "le-node-1", corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		})
		_, err = schedClient.SchedulingV1().Queues().Create(baseCtx, &schedv1.Queue{
			Name: "le-queue",
			Spec: schedv1.QueueSpec{
				Quota: schedv1.QuotaSpec{
					Max: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")},
				},
			},
		}, metav1.CreateOptions{})
		require.NoError(t, err)

		// Leader reconciles initial EffectiveMax = 4 CPU.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := schedClient.SchedulingV1().Queues().Get(baseCtx, "le-queue", metav1.GetOptions{})
			require.NoError(c, err)
			cpuQty := got.Status.Quota.EffectiveMax[corev1.ResourceCPU]
			assert.Equal(c, int64(4), cpuQty.Value())
		}, 5*time.Second, 50*time.Millisecond)

		// Stop leader -> ReleaseOnCancel releases the Lease, standby acquires it.
		cancelLeader()

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			lease, err := k8sClient.CoordinationV1().Leases(nsName).Get(baseCtx, leCfg.LeaderElection.LeaseName, metav1.GetOptions{})
			require.NoError(c, err)
			require.NotNil(c, lease.Spec.HolderIdentity)
			assert.NotEmpty(c, *lease.Spec.HolderIdentity)
			assert.NotEqual(c, firstHolder, *lease.Spec.HolderIdentity, "standby should take over the Lease")
		}, 5*time.Second, 50*time.Millisecond)

		// Add another node (4 CPU) -> new leader (standby) reconciles EffectiveMax = 8 CPU.
		createNodeWithAllocatable(t, baseCtx, k8sClient, "le-node-2", corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		})

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := schedClient.SchedulingV1().Queues().Get(baseCtx, "le-queue", metav1.GetOptions{})
			require.NoError(c, err)
			cpuQty := got.Status.Quota.EffectiveMax[corev1.ResourceCPU]
			assert.Equal(c, int64(8), cpuQty.Value())
		}, 5*time.Second, 50*time.Millisecond)
	})
}
