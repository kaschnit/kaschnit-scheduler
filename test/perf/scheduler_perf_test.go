//go:build perf

package perf_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	schedv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	"github.com/kaschnit/kaschnit-scheduler/internal/testutil/kubetest"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/cache"
)

type boundPodTracker struct {
	mu      sync.Mutex
	bound   map[types.UID]struct{}
	count   atomic.Int64
	target  int64
	doneCh  chan struct{}
	waiting bool
}

func newBoundPodTracker(b *testing.B, h *kubetest.Harness) *boundPodTracker {
	b.Helper()

	tracker := &boundPodTracker{
		bound: make(map[types.UID]struct{}),
	}

	podInformer := h.InformerFactory().Core().V1().Pods().Informer()
	reg, err := podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if pod, ok := obj.(*corev1.Pod); ok && pod.Namespace == h.Namespace && pod.Spec.NodeName != "" {
				tracker.recordBound(pod.UID)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if pod, ok := newObj.(*corev1.Pod); ok && pod.Namespace == h.Namespace && pod.Spec.NodeName != "" {
				tracker.recordBound(pod.UID)
			}
		},
		DeleteFunc: func(obj any) {
			if pod, ok := obj.(*corev1.Pod); ok && pod.Namespace == h.Namespace {
				tracker.recordDeleted(pod.UID)
			} else if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				if pod, ok := d.Obj.(*corev1.Pod); ok && pod.Namespace == h.Namespace {
					tracker.recordDeleted(pod.UID)
				}
			}
		},
	})
	require.NoError(b, err)
	b.Cleanup(func() {
		_ = podInformer.RemoveEventHandler(reg)
	})

	return tracker
}

func (t *boundPodTracker) recordBound(uid types.UID) {
	t.mu.Lock()
	if _, exists := t.bound[uid]; !exists {
		t.bound[uid] = struct{}{}
		n := t.count.Add(1)
		if t.waiting && n >= t.target {
			close(t.doneCh)
			t.waiting = false
		}
	}
	t.mu.Unlock()
}

func (t *boundPodTracker) recordDeleted(uid types.UID) {
	t.mu.Lock()
	if _, exists := t.bound[uid]; exists {
		delete(t.bound, uid)
		t.count.Add(-1)
	}
	t.mu.Unlock()
}

func (t *boundPodTracker) waitForBound(b *testing.B, ctx context.Context, want int) {
	b.Helper()

	t.mu.Lock()
	if int(t.count.Load()) >= want {
		t.mu.Unlock()
		return
	}
	ch := make(chan struct{})
	t.target = int64(want)
	t.doneCh = ch
	t.waiting = true
	t.mu.Unlock()

	select {
	case <-ch:
	case <-time.After(120 * time.Second):
		b.Fatalf("timed out waiting for %d bound pods (got %d)", want, t.count.Load())
	case <-ctx.Done():
		b.Fatalf("context cancelled waiting for %d bound pods: %v", want, ctx.Err())
	}
}

func createPodsParallel(b *testing.B, h *kubetest.Harness, count int, buildOpts func(i int) []kubetest.PodOption) {
	b.Helper()

	workers := min(32, max(1, count))
	idxCh := make(chan int, count)
	for i := range count {
		idxCh <- i
	}
	close(idxCh)

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range idxCh {
				h.CreatePod(b, buildOpts(i)...)
			}
		})
	}
	wg.Wait()
}

func waitForPendingCount(b *testing.B, ctx context.Context, h *kubetest.Harness, want int) {
	b.Helper()

	err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, 60*time.Second, true, func(_ context.Context) (bool, error) {
		pending, _ := h.Scheduler.SchedulingQueue.PendingPods()
		return len(pending) >= want, nil
	})
	require.NoError(b, err, "timed out waiting for %d pending pods in scheduling queue", want)
}

func deleteAllPodsWait(b *testing.B, ctx context.Context, h *kubetest.Harness) {
	b.Helper()

	err := h.K8sClient().CoreV1().Pods(h.Namespace).DeleteCollection(
		ctx, metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))}, metav1.ListOptions{},
	)
	require.NoError(b, err)

	err = wait.PollUntilContextTimeout(ctx, 25*time.Millisecond, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		list, err := h.ListPods(ctx)
		return err == nil && len(list.Items) == 0, err
	})
	require.NoError(b, err)
}

func BenchmarkSchedulePods(b *testing.B) {
	cluster := kubetest.StartEnvTestCluster(b)

	cases := []struct {
		name      string
		numNodes  int
		numQueues int
		batchSize int
	}{
		{name: "10nodes_2queues_50pods", numNodes: 10, numQueues: 2, batchSize: 50},
		{name: "50nodes_10queues_100pods", numNodes: 50, numQueues: 10, batchSize: 100},
		{name: "500nodes_20queues_10000pods", numNodes: 500, numQueues: 20, batchSize: 10000},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			h := kubetest.NewHarness(b, cluster)
			tracker := newBoundPodTracker(b, h)

			h.CreateReadyNodes(b, tc.numNodes, corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("64Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			})

			queues := make([]*schedv1.Queue, tc.numQueues)
			for i := range tc.numQueues {
				queues[i] = &schedv1.Queue{
					Name: fmt.Sprintf("perf-queue-%d", i),
					Spec: schedv1.QueueSpec{
						Quota: schedv1.QuotaSpec{
							Max: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("100000"),
								corev1.ResourceMemory: resource.MustParse("100000Gi"),
							},
						},
					},
				}
			}
			h.CreateQueues(b, queues...)

			var totalPodsScheduled int
			var totalElapsed time.Duration

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				createPodsParallel(b, h, tc.batchSize, func(p int) []kubetest.PodOption {
					return []kubetest.PodOption{
						kubetest.WithQueue(fmt.Sprintf("perf-queue-%d", p%tc.numQueues)),
						kubetest.WithDummyContainer(corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("128Mi"),
						}),
					}
				})
				waitForPendingCount(b, b.Context(), h, tc.batchSize)

				b.StartTimer()
				start := time.Now()
				for range tc.batchSize {
					h.ScheduleOne(b)
				}
				tracker.waitForBound(b, b.Context(), tc.batchSize)
				totalElapsed += time.Since(start)
				totalPodsScheduled += tc.batchSize
				b.StopTimer()

				deleteAllPodsWait(b, b.Context(), h)
			}

			if totalElapsed > 0 {
				b.ReportMetric(float64(totalPodsScheduled)/totalElapsed.Seconds(), "pods/s")
			}
		})
	}
}

func BenchmarkSchedulePreemption(b *testing.B) {
	cluster := kubetest.StartEnvTestCluster(b)

	const (
		numNodes      = 10
		numQueues     = 5
		numVictims    = 40
		numPreemptors = 10
	)

	h := kubetest.NewHarness(b, cluster)
	tracker := newBoundPodTracker(b, h)

	h.CreatePriorityClasses(b,
		kubetest.NewPC("perf-low", -100, false),
		kubetest.NewPC("perf-high", 100, true),
	)

	h.CreateReadyNodes(b, numNodes, corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("4"),
		corev1.ResourceMemory: resource.MustParse("64Gi"),
		corev1.ResourcePods:   resource.MustParse("110"),
	})

	preemptAll := schedv1.PreemptionSpec{
		Preempts:    schedv1.PreemptionEverything(),
		PreemptedBy: schedv1.PreemptionEverything(),
	}
	queues := make([]*schedv1.Queue, numQueues)
	for i := range numQueues {
		queues[i] = &schedv1.Queue{
			Name: fmt.Sprintf("perf-queue-%d", i),
			Spec: schedv1.QueueSpec{
				Quota: schedv1.QuotaSpec{
					Max: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("8"),
						corev1.ResourceMemory: resource.MustParse("1000Gi"),
					},
				},
				Preemption: preemptAll,
			},
		}
	}
	h.CreateQueues(b, queues...)

	var totalPreemptions int
	var totalElapsed time.Duration

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		createPodsParallel(b, h, numVictims, func(v int) []kubetest.PodOption {
			return []kubetest.PodOption{
				kubetest.WithQueue(fmt.Sprintf("perf-queue-%d", v%numQueues)),
				kubetest.WithPriorityClass("perf-low"),
				kubetest.WithDummyContainer(corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"),
				}),
			}
		})
		waitForPendingCount(b, b.Context(), h, numVictims)
		for range numVictims {
			h.ScheduleOne(b)
		}
		tracker.waitForBound(b, b.Context(), numVictims)

		createPodsParallel(b, h, numPreemptors, func(p int) []kubetest.PodOption {
			return []kubetest.PodOption{
				kubetest.WithQueue(fmt.Sprintf("perf-queue-%d", p%numQueues)),
				kubetest.WithPriorityClass("perf-high"),
				kubetest.WithDummyContainer(corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("2"),
				}),
			}
		})
		waitForPendingCount(b, b.Context(), h, numPreemptors)

		b.StartTimer()
		start := time.Now()
		for range numPreemptors {
			h.ScheduleOne(b)
		}
		totalElapsed += time.Since(start)
		totalPreemptions += numPreemptors
		b.StopTimer()

		deleteAllPodsWait(b, b.Context(), h)
	}

	if totalElapsed > 0 {
		b.ReportMetric(float64(totalPreemptions)/totalElapsed.Seconds(), "preemptions/s")
	}
}
